"""Build D94's public scope from the frozen lane inventories without opening prepared data."""
import json

from mixed import H, bound, need, setup

# (dimension, physical field, lag in calendar months); None is report membership.
RULES={
    'AssetGrowth_q': ([('ARQ','assets',0),('ARQ','assets',12)], True, {},
        'Missing required amount yields null or held per evidence. A zero denominator is held as unbound nonfinite.'),
    'CapTurnover_q': ([('ARQ','revenue',0),('ARQ','assets',3)], True, {},
        '0/0 follows the source NaN drop. A nonzero numerator over zero is held as unbound nonfinite.'),
    'ChTax': ([('ARQ','taxexp',0),('ARQ','taxexp',12),('ARY','assets',12),('ARY',None,0)], True, {},
        'Current ARY requires membership only. A zero lagged annual asset is held as unbound nonfinite.'),
    'GPlag_q': ([('ARQ','revenue',0),('ARQ','cor',0),('ARQ','assets',3)], False,
        {'forward_fill':['revenue','cor','assets']},
        'Null or zero lagged asset follows the explicit source null branch.'),
    'OPLeverage_q': ([('ARQ','sgna',0),('ARQ','cor',0),('ARQ','assets',0)], True,
        {'true_source_null_to_zero':['sgna']},
        '0/0 follows the source NaN drop. Nonzero numerator over zero is held as unbound nonfinite.'),
    'OperProfRDLagAT_q': ([('ARQ','revenue',0),('ARQ','cor',0),('ARQ','sgna',0),('ARQ','rnd',0),
                            ('ARQ','assets',3)], True, {'true_source_null_to_zero':['rnd']},
        'A zero lagged asset is held as unbound nonfinite. SGA retains its own missing state.'),
    'rd_sale_q': ([('ARQ','rnd',12),('ARQ','revenue',12)], False, {'forward_fill':['rnd','revenue']},
        'A computed zero and the source 0/0 NaN drop are null. Nonzero over zero is held as unbound nonfinite.'),
    'sgr_q': ([('ARQ','revenue',0),('ARQ','revenue',12)], True, {},
        'Zero or null lagged revenue follows the explicit source null branch.')
}
ROLE={'assets':'balance_sheet_stock','revenue':'reported_period_revenue_flow',
      'cor':'reported_period_cost_of_revenue_flow','rnd':'reported_period_R&D_expense_flow',
      'sgna':'reported_period_SG&A_expense_flow','taxexp':'reported_period_tax_expense_flow',
      None:'report_catalog_membership_only'}

def describe(b):
    p=b.plan
    srcs=json.loads(bound(b.pins['V9_exact_contract']))['sources']
    need({s['name'] for s in srcs}==set(RULES),'D94_WINDOW_RULES_EXACT8')
    rows=[]
    for s in sorted(srcs,key=lambda r:r['source_id']):
        fields,cur,fill,missing=RULES[s['name']]
        need({f for _,f,_ in fields if f}==set(s['numeric_fields']),'D94_SOURCE_FIELD_UNION')
        rows.append(dict(source_id=s['source_id'],source_version=s['source_version'],
            project_definition_version=s['project_definition_version'],original_source=s['source_file'],
            original_formula=s['original_formula'],dimension=s['dimension'],
            current_quarter_membership=cur,source_branch=missing,source_fill=fill,
            required_inputs=[dict(dimension=d,field=f,economic_role=ROLE[f],lag_calendar_months=l)
                             for d,f,l in fields]))
    windows=dict(source_count=len(rows),source_windows=rows,
       quarter=dict(grid='ARQ_ONLY', start='max(report_month + 3, selected_field_filing_month)',
          carry_months=3, maximum_months_report_to_filing=6, right_clock='strict next XNAS close after filing day',
          model_clock='strict next XNAS close after first day of projected month',
          time_rule='known after both clocks, with vintages and notices selected at the score cutoff',
          substitute_from_ART_MR_TTM_FOUR_QUARTER_AVERAGE=False),
       annual=dict(source='ChTax',grid='ARY_ONLY',start='report_month + 6',inclusive_end='report_month + 17',
          time_rule='native filing clock and model month-start clock both required',
          current_amount_reliance=False, current_membership_latest_visible_reportperiod=True),
       units=dict(input='native reported currency, vendor units, scale_power10=0',
          output='dimensionless ratio, exact rational',currency='same conditional snapshot currency/entity; no FX',
          source_public_date='AR filing day only',actual_published_at=None,actual_available_at=None),
       strict_four_quarters=False,original_Compustat_PIT_equivalence=False)
    groups=b.bucket.layout(p)
    keys=b.bucket.keys_for(p,p['targets'])
    need(len(groups)==64 and len(keys)==20720,'D94_EXACT_OUTPUT_GEOMETRY')
    inputs=[p['reference_snapshot'],*(x for y in p['prepared_reads']['parts'] for x in y['files'].values())]
    need(len(inputs)==len({x['path'] for x in inputs})==709 and sum(x['bytes'] for x in inputs)==350760923,
         'D94_EXACT_PREPARED_BYTESET')
    p.update(dependency_pins=b.pins, key_schema=['security_id','source_id','period_id','component_id'],
             key_component='raw_exact', expected_keys_sha256=b.bucket.key_digest(keys),
             buckets=[dict(bucket=j,natives=len(n),keys=8*len(n),
                           keys_sha256=b.bucket.key_digest(b.bucket.keys_for(p,n))) for j,n in groups.items()],
             real_prepared_body_reads_this_delivery=0, real_formula_calls_this_delivery=0,
             code_bindings=dict(load='mixed.adapt_stack + D92 PreparedReader and D94 dimension-specific load_pool',
                 calculate='mixed.calculate_mixed + D60/D51/B36/V9.2 frozen source math',
                 write='D93 execute_buckets(calculation=...)'),
             exact_delta=['retain supplied ARQ rows and both supported report dimensions',
                          'use ARQ-only context for seven sources and ARY+ARQ only for ChTax',
                          'bind ChTax current annual membership to catalogue locator and both clocks',
                          'preserve a required missing proxy month as HELD when prepared catalog coverage is unproved',
                          'use existing atomic output, source equations, approved branch and decision clocks'],
             reuse='same D90+D91 storage and D92 path+SHA set; one projected read per prepared file during a released run')
    return p, windows

if __name__=='__main__':
    b=setup()
    plan,windows=describe(b)
    b.d92.write_json(H/'execution_plan.json',plan)
    b.d92.write_json(H/'source_windows.json',windows)
    print('D94_METADATA',len(plan['sources']),plan['expected_keys'],plan['expected_keys_sha256'])
