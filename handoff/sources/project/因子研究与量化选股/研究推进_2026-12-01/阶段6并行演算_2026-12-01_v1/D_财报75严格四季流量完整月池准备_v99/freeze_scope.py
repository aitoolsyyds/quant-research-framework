"""Freeze D89's 75-source lane, its exact inputs and existing operator contracts."""
import ast
from collections import Counter
import json
from pathlib import Path

from flow import H,setup,bound,independent_input_interface,pin,require

DAYS={'inv_days','rec_days','ap_days','cash_conversion'}
CE={'dsale_dinv':('revenue','inventory'),'dsale_drec':('revenue','receivables'),
    'dgp_dsale':('gp','revenue'),'dsale_dsga':('revenue','sgna')}
MEAN={'at_turnover':'assets','inv_turnover':'inventory','rec_turnover':'receivables',
      'ap_turnover':'payables','inv_days':'inventory','rec_days':'receivables','ap_days':'payables'}
EFF_FLOW={'at_turnover':'revenue','inv_turnover':'cor','rec_turnover':'revenue',
          'ap_turnover':'cor','inv_days':'cor','rec_days':'revenue','ap_days':'cor'}
FIN={'netis':('ncfcommon','ncfdebt'),'eqnetis':('ncfcommon',),'dbnetis':('ncfdebt',),
     'eqnpo':('ncfcommon','ncfdiv')}


def literal(data,name):
    nodes=[x for x in ast.parse(data).body if isinstance(x,ast.Assign) and
           any(isinstance(k,ast.Name) and k.id==name for k in x.targets)]
    require(len(nodes)==1,'D99_FROZEN_'+name)
    return ast.literal_eval(nodes[0].value)


def at(field,lag=0,role='raw'):
    return lag,field,role


def gp(lag=0):
    return [at('gp',lag,'ary_reported_gp_first'),at('revenue',lag,'arq_or_ary_true_null_gp'),
            at('cor',lag,'arq_or_ary_true_null_gp')]


def formula_slots(name,kind,ops):
    suffix=kind.rsplit('_v',1)[-1]
    if suffix=='10':
        n,d,mode,l=literal(ops,'EXPRESSIONS')[name]
        return ((gp() if n=='gp' else [at(n)])+[at(d,l,'at_x' if d=='assets' else 'raw')],
                l,'safe_div_mode_'+str(mode))
    if suffix in ('11','13'):
        if name=='saleq_gr1':
            return [at('revenue',l,'raw_single_quarter') for l in (0,12)],12,'ARQ lag sale > 0; ARY explicit NULL'
        if name=='cash_conversion':
            return ([at(f,l,'mean_year') for f in ('inventory','payables','receivables') for l in (0,12)]
                    +[at('cor'),at('revenue')],12,'mode1 denominators; negative final days source NULL')
        f=MEAN[name]
        slots=[at(f,l,'mean_year_at_x' if f=='assets' else 'mean_year') for l in (0,12)]+[at(EFF_FLOW[name])]
        if name=='ap_turnover':
            slots+=[at('inventory',l) for l in (0,12)]
        return slots,12,'safe_div_mode_1; mean year may use other endpoint for explicit raw source NULL only'
    if suffix=='12':
        base,end=name.split('_gr')
        h=36 if end.startswith('3') else 12
        f=literal(ops,'FIELDS')[base]
        slots=[x for l in (0,h) for x in (gp(l) if f=='gp' else [at(f,l)])]
        if end.endswith('a'):
            return slots+[at('assets',0,'at_x')],h,'current assets > 0'
        return slots,h,'lagged flow > 0'
    if suffix in ('14','16'):
        if name in CE:
            slots=[x for l in (0,12,24) for f in CE[name] for x in (gp(l) if f=='gp' else [at(f,l)])]
            return slots,24,'sum of lag12 and lag24 > 0 for each component'
        if name=='rd5_at':
            return [at('rnd',l) for l in (0,12,24,36,48)]+[at('assets',0,'at_x')],48,'safe_div_mode_3'
        if name in ('ocf_at_chg1','cfoa_ch5'):
            h=60 if name=='cfoa_ch5' else 12
            return [at(f,l,'at_x' if f=='assets' else 'raw') for l in (0,h) for f in ('assets','ncfo')],h,'safe_div_mode_3 at both endpoints'
        if name in ('sale_nwc','profit_cl'):
            if name=='sale_nwc':
                return [at('revenue'),at('assetsc',0,'ca_x'),at('liabilitiesc',0,'cl_x')],0,'safe_div_mode_3'
            return [at('ebitda'),at('liabilitiesc',0,'cl_x')],0,'safe_div_mode_1'
        f='ncff' if name.startswith('fincf') else 'ncfo'
        if '_gr' in name:
            h=36 if '_gr3' in name else 12
            return [at(f),at(f,h),at('assets',0,'at_x')],h,'safe_div_mode_3'
        _,den=name.split('_')
        d,role={'at':('assets','at_x'),'cl':('liabilitiesc','cl_x'),'sale':('revenue','raw')}[den]
        return [at(f),at(d,0,role)],0,'safe_div_mode_'+('3' if name=='ocf_at' else '1')
    if suffix=='15':
        base,gr,tail=name.partition('_gr')
        f=FIN[base if gr else name.removesuffix('_at')]
        h=(36 if tail=='3a' else 12) if gr else 0
        return ([at(k,l,'negative_native_dividend' if k=='ncfdiv' else 'raw')
                 for k in f for l in ((0,h) if h else (0,))]+[at('assets',0,'at_x')],
                h,'safe_div_mode_'+('3' if h else '1'))
    if suffix=='17':
        return [at('ebt'),at('taxexp')],0,'native EBT > 0'
    require(suffix=='20','D99_OPERATOR_FAMILY:'+kind)
    if name in ('op_at','op_atl1'):
        h=12 if name.endswith('l1') else 0
        return [at('assets',h,'at_x'),at('ebitda'),at('rnd',0,'true_prepared_NULL_zero')],h,'required at_x > 0'
    if name.startswith('opex_'):
        h=36 if name.endswith('3') else 12 if name.endswith('1') else 0
        f=[at(k,l) for k in ('cor','opex') for l in ((0,h) if h else (0,))]
        return (f if h else f+[at('assets',0,'at_x')]),h,'lag total cost > 0' if h else 'safe_div_mode_1'
    h=36 if '_gr3' in name else 12
    return [at(f,l) for f in ('ebitda','intexp') for l in (0,h)]+[at('assets',0,'at_x')],h,'safe_div_mode_3'


def compile_scope(b):
    p=b.plan
    k=b.stack(p)
    specs=k.d51.base.B36.SPECS
    windows=[]
    operator_text={}
    context_flows={}
    for card in p['operator_cards']:
        s=specs[card['source_id']]
        e=s['source_entry']
        require(card['formula_operator_pin']==s['operator'] and card['formula_context_pin']==s['context']
                and e['source_id']==card['source_id'],'D99_EXACT_ADOPTED_SOURCE')
        op,ct=s['operator'],s['context']
        if op['path'] not in operator_text:
            operator_text[op['path']]=bound(op)
        if ct['path'] not in context_flows:
            context_flows[ct['path']]=literal(bound(ct),'FLOWS')
        fields=set(e['numeric_fields'])
        name=e['name']
        slots,h,guard=formula_slots(name,card['operator_group'],operator_text[op['path']])
        effective=set(card['effective_numeric_fields'])
        use={f for l,f,r in slots}
        require(use<=fields<=set(p['numeric_fields']) and use<=effective,'D99_UNBOUND_OCCUPAND:'+card['source_id'])
        require((name in DAYS)==(card['output_unit']=='DAYS'),'D99_UNIT')
        single=e.get('single_quarter',False)
        require(single==(name=='saleq_gr1'),'D99_SINGLE_QUARTER_EXCEPTION')
        formula=e.get('original_formula',e.get('formula'))
        require(formula is not None,'D99_SOURCE_FORMULA_METADATA')
        adoption=s.get('root_receipts') or [k.d51.base.B36.S32['adoption']]
        aggregated=sorted({f for l,f,r in slots if f in context_flows[ct['path']] and f!='gp' and not single})
        windows.append(dict(source_id=card['source_id'],source_version=card['source_version'],
            project_version=card['project_version'],output_component='raw_exact',output_unit=card['output_unit'],
            operator_group=card['operator_group'],operator=op,context=ct,
            source_formula=formula,adoption_receipts=adoption,
            numeric_slots=[dict(lag_calendar_months=l,field=f,role=r) for l,f,r in sorted(set(slots))],
            arity_unique_field_lag_role=len(set(slots)),strict_arq_aggregated_fields=aggregated,
            numeric_contract_fields=sorted(fields),registered_non_operand_channels=sorted(effective-use),
            calendar_lags=sorted({l for l,f,r in slots}),required_count_above_months=h or None,
            denominator_or_branch_guard=guard,
            arq_single_quarter=single,ary_direct_amount=not single,
            flow_missing='require exact 4 consecutive fiscal labels and common implied FY end; missing Q4 alternate HELD when used'
                         if aggregated else 'source-specific direct field policy',
            lag_missing='hold a missing exact required endpoint; no previous row substitution'))
    counts=Counter(x['operator_group'] for x in windows)
    require(len(counts)==9 and sum(counts.values())==75,'D99_75_DEFINITION_COVERAGE')
    planned_nodes=b.bucket.keys_for(p,p['targets'])
    groups=b.bucket.layout(p)
    paths=[p['reference_snapshot'],*(v for x in p['prepared_reads']['parts'] for v in x['files'].values())]
    require(len(planned_nodes)==194250 and len(groups)==64 and len({x['path'] for x in paths})==len(paths)==709
          and sum(x['bytes'] for x in paths)==350760923,'D99_FROZEN_PREPARED_AND_OUTPUT_SCOPE')
    io=independent_input_interface(p)
    p.update(status='D99_COMPLETE_PUBLIC_PLAN_REAL_RUN_PENDING_RELEASE',dependency_pins=b.pins,
      expected_keys_sha256=b.bucket.key_digest(planned_nodes),key_component='raw_exact',
      buckets=[dict(bucket=i,natives=len(n),keys=len(n)*75,keys_sha256=b.bucket.key_digest(b.bucket.keys_for(p,n)))
               for i,n in groups.items()],
      independent_sample_interface=io,original_709_payload_reads_this_delivery=0,
      C102_sample_payload_reads_this_delivery=0,real_formula_calls_this_delivery=0,
      runtime_resource_note='Inherited bounds are not adopted for D99 real execution. D98 six-field flow used 2.77 GB RSS. '
                   'Select an explicit prospective full-pool bound or a bounded provider before actual execution; 25-field peak is unmeasured.',
      scope_limits=['public and artificial only',*p['scope_limits'][1:]])
    c=dict(status='D99_EXACT75_FLOW_CONTRACT',sources=windows,operator_group_counts=dict(counts),
       numeric_projection=p['numeric_fields'],
       common=dict(ary='annual source values consumed directly',arq='strict 4 consecutive fiscal-quarter flow sum',
          explicit_exception='saleq_gr1 uses single ARQ quarter and ARY source NULL',stock='point-in-time report balance, no summation',
          report_age=[4,18],current_report_anchor='strict next XNAS close after end of report month + 4',
          native_filing_anchor='strict next XNAS close after AR filing day',
          required_clock='max of actually needed model and native availability clocks',
          time_selection='field-local latest visible filing at decision; visible damaged version cannot regress to old valid',
          nonreliance='apply existing D51 scope/version rules; preserve HELD for unproved needs',
          actual_available_at=None,actual_published_at=None,scale_power10=0,fx=None,
          currency='one native identity within declared snapshot reporting-currency boundary',
          max_formula_calendar_lag_months=60,max_eligible_flow_input_months_before_scoring_month=87,
          source_gaps='no TTM or YTD construction substitutes; count is calendar-month extent, not number of statements'))
    return p,c


if __name__=='__main__':
    b=setup()
    p,c=compile_scope(b)
    b.d92.write_json(H/'execution_plan.json',p)
    b.d92.write_json(H/'source_specs.json',c)
    b.d92.write_json(H/'c102_sample_interface.json',p['independent_sample_interface'])
    print('D99_EXACT_SCOPE',len(c['sources']),p['expected_keys'],p['expected_keys_sha256'])
