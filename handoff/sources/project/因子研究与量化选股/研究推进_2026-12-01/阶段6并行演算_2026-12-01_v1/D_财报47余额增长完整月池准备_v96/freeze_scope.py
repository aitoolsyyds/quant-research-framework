"""Document the exact registered balance operands and freeze the shared input geometry."""
import ast
import json
from pathlib import Path

from balance import H,bound,require,setup

# Physical leaves of the frozen composite helpers, in operator read order.
COMPOSITE={
    'coa':[('assetsc','ca_x'),('cashneq','raw')],
    'ncoa':[('assets','at_x'),('assetsc','ca_x'),('investmentsnc','raw_null_to_zero')],
    'fna':[('investmentsc','raw_null_to_zero'),('investmentsnc','raw_null_to_zero')],
    'nwc':[('assetsc','ca_x'),('liabilitiesc','cl_x')],
    'nca':[('assets','at_x'),('assetsc','ca_x')],
    'ncl':[('liabilities','raw'),('liabilitiesc','cl_x')],
}

def literal_maps(src):
    out={}
    for node in ast.parse(src).body:
        if isinstance(node,ast.Assign) and len(node.targets)==1 and isinstance(node.targets[0],ast.Name):
            if node.targets[0].id in ('RATIOS','GROWTH_FIELDS','CHANGE_FIELDS'):
                out[node.targets[0].id]=ast.literal_eval(node.value)
    require(len(out)==3,'D96_EXACT_FROZEN_V5_OPERAND_TABLES')
    return out

def operands(card,maps):
    name=card['source_id'].split(':')[-1]
    group=card['operator_group']
    if 'horizon_calendar_months' in card['source_parameters']:
        h=card['source_parameters']['horizon_calendar_months']
        return 'asset_growth',h,None,[(0,'assets','at_x'),(h,'assets','at_x')]
    if name in maps['RATIOS']:
        n,d,mode=maps['RATIOS'][name]
        nr={'ca_cl':'ca_x','cl_lt':'cl_x'}.get(name,'raw')
        dr={'cash_at':'at_x','ca_cl':'cl_x','cash_cl':'cl_x'}.get(name,'raw')
        return 'ratio',0,mode,[(0,n,nr),(0,d,dr)]
    if name=='nwc_at':
        return 'ratio',0,1,[(0,f,r) for f,r in COMPOSITE['nwc']]+[(0,'assets','at_x')]
    if name=='caliq_cl':
        return 'ratio',0,3,[(0,'assetsc','ca_x'),(0,'inventory','raw'),(0,'cashneq','raw_fallback'),
                           (0,'receivables','raw_fallback'),(0,'liabilitiesc','cl_x')]
    if name=='aliq_at':
        leaves=[('cashneq','raw')]+COMPOSITE['coa']+[('assets','at_x'),('assetsc','ca_x'),
                                                      ('intangibles','raw_null_to_zero')]
        return 'ratio_lagged_assets',12,3,[(0,f,r) for f,r in leaves]+[(12,'assets','at_x')]
    base,suffix=name.split('_gr')
    h=36 if suffix.startswith('3') else 12
    if group=='D_JKP共享余额算子_v5':
        if suffix.endswith('a'):
            leaves=[(maps['CHANGE_FIELDS'][base],'raw')]
        else:
            leaves=[(maps['GROWTH_FIELDS'][base],{'ca':'ca_x','cl':'cl_x'}.get(base,'raw'))]
    elif base=='oa':
        leaves=COMPOSITE['coa']+COMPOSITE['ncoa']
    else:
        leaves=COMPOSITE[base]
    reads=[(lag,f,r) for lag in (0,h) for f,r in leaves]
    if suffix.endswith('a'):
        return 'change_over_current_assets',h,None,reads+[(0,'assets','at_x')]
    return 'growth',h,None,reads

def compile_scope(b):
    p=b.plan
    k=b.stack(p)
    specs=k.d51.base.B36.SPECS
    compatible={}
    for card in p['operator_cards']:
        for pin in (card['formula_operator_pin'],card['formula_context_pin']):
            if pin and pin['path'] not in compatible:
                compatible[pin['path']]=pin
                bound(pin)
    v5=next(v for v in compatible.values() if Path(v['path']).name=='operators_v5_1.py')
    tables=literal_maps(bound(v5))
    windows=[]
    for c in p['operator_cards']:
        native=specs[c['source_id']]
        require(c['formula_operator_pin']==native['operator'] and c['formula_context_pin']==native['context'],
                'D96_FORMULA_AND_CONTEXT_PIN')
        operation,h,mode,reads=operands(c,tables)
        entry=native.get('source_entry') or {}
        declared=set(entry.get('numeric_fields',('assets',)))
        used={f for _,f,_ in reads}
        require(used<=declared and used<=set(c['effective_numeric_fields'])
                and declared<=set(p['numeric_fields']),'D96_OPERAND_DECLARATION:'+c['source_id'])
        slots=sorted(set(reads))
        windows.append(dict(source_id=c['source_id'],source_version=c['source_version'],
              project_version=c['project_version'],kind=operation,arity_unique_report_field_role=len(slots),
              same_dimension_operand_slots=[dict(lag_calendar_months=l,field=f,role=r) for l,f,r in slots],
              branch_dimensions=c['dimensions'],lag_months=h,count_rule='report_month-first_visible_report_month+1>'+str(h) if h else None,
              denominator_rule=('denominator != 0' if mode==1 else 'denominator > 0' if mode==3 else
                                'current at_x > 0' if operation=='change_over_current_assets' else 'lag at_x/stock > 0'),
              raw_null_is_distinct_from_unresolved_helper=True,
              registered_channels_not_direct_amount_operands=sorted(declared-used),
              source_formula=entry.get('original_formula') or 'CURRENT_AT_X / EXACT_LAGGED_AT_X - 1',
              source_registration=native['root_receipts'],operator=c['formula_operator_pin'],context=c['formula_context_pin'],
              output_unit=c['output_unit'],output_component='raw_exact'))
    groups=b.bucket.layout(p)
    keys=b.bucket.keys_for(p,p['targets'])
    inputs=[p['reference_snapshot'],*(f for part in p['prepared_reads']['parts'] for f in part['files'].values())]
    require(len(keys)==121730 and len(groups)==64 and len(inputs)==len({f['path'] for f in inputs})==709
            and sum(f['bytes'] for f in inputs)==350760923,'D96_EXACT_DATA_AND_KEY_GEOMETRY')
    p.update(dependency_pins=b.pins,key_schema=['security_id','source_id','period_id','component_id'],
        expected_keys_sha256=b.bucket.key_digest(keys),key_component='raw_exact',
        buckets=[dict(bucket=i,natives=len(n),keys=len(n)*47,keys_sha256=b.bucket.key_digest(b.bucket.keys_for(p,n)))
                 for i,n in groups.items()],
        scope_changes=['admit ARY and ARQ prepared report rows by reusing frozen D94 dimension binding',
                       'use the same D92 grouped lookup, D60 report/field selection, D31 merge and D93 atomic writer',
                       'change requests to the exact D89 balance/growth group and field projection'],
        scope_limits=['D90/D91 prepared data remain unopened in this public run.',
                      *p['scope_limits'][1:]],
        independent_arithmetic_status='PENDING_FUTURE_REAL_COMPARISON',
        real_prepared_opens=0,real_formula_calls=0,old_values_reads=0)
    contract=dict(status='D96_47_EXACT_SOURCE_INPUT_CONTRACT',sources=windows,numeric_union=p['numeric_fields'],
       interpretation=dict(AR_dimensions=['ARY','ARQ'],strict_four_quarters_sources=0,ART_or_MR=False,
           report_age_range_inclusive=[4,18],lag_axis='exact fiscal report month within selected dimension',
           count='calendar months from first visible report month to current report inclusive',
           filing_day_clock='strict next XNAS session close after AR filing day',
           current_report_model_clock='strict next XNAS session close after month end of report month + 4',
           decision_at=p['decision_at'],actual_published_at=None,actual_available_at=None,
           merge='finite annual on same or newer report date; finite newer quarter can win; potentially preferred unresolved branch remains HELD',
           no_prior_good_fallback_for_visible_late_bad=True,
           native_snapshot_conditions='unit scale 0; no FX; same native and declared snapshot currency/entity only',
           author_CRSP_and_Compustat_full_equivalence=False,
           coverage='prepared scope does not certify catalog completeness or all historical filing timestamps',
           hold_rule='missing required exact month stays HELD; true source NULL/mode-defined null retained'))
    return p,contract

if __name__=='__main__':
    b=setup()
    p,c=compile_scope(b)
    b.d92.write_json(H/'execution_plan.json',p)
    b.d92.write_json(H/'source_windows.json',c)
    print('D96_FROZEN_SCOPE',len(c['sources']),p['expected_keys'],p['expected_keys_sha256'])
