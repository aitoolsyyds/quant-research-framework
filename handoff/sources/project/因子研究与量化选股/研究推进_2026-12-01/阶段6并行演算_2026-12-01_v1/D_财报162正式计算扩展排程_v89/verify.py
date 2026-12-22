"""Read back the plan without touching underlying typed data pages."""
import json
import os
from collections import Counter
from pathlib import Path

H=Path(__file__).resolve().parent
def read(name):
    return json.loads((H/name).read_bytes())

def main():
    sources=read('fiscal162_sources.json')
    sm=read('plan_summary.json')
    physical=read('shared_physical_ceiling.json')
    next_batch=read('first_batch_plan.json')
    metadata=read('metadata_receipt.json')
    rows=sources['all_162_individual_rows']
    by_source={x['source_id']:x for x in rows}
    assert len(set(by_source).intersection(sources['skipped_six_unchanged']))==0
    assert len(rows)==len(by_source)==162 and sum(x['strict_four_quarters'] for x in rows)==79
    assert all(x['full_month_state']=='FORMAL_FULL_POOL_SUPPLY_AND_ADAPTER_NOT_EXECUTED' for x in rows)
    assert sum(x['first_batch_candidate'] for x in rows)==28
    assert not any(x['D73_standalone_sufficient'] for x in rows)
    assert {gid for g in sm['groups'] for gid in g['source_ids']}==set(by_source)
    assert sum(g['full_period_keys'] for g in sm['groups'])==sm['total_fiscal_raw_keys_for_same_fiscal_adopted_grid']==79327674
    assert len(physical['parts'])==177==len(set(x['part_id'] for x in physical['parts']))
    totals=Counter()
    groups=Counter()
    floor=0
    for part in physical['parts']:
        a,b=part['ordinal']
        assert a==floor and b>=a
        floor=b+1
        for role,v in part['roles'].items():
            gs=v['groups']
            assert gs[0]['ordinal'][0]==a and gs[-1]['ordinal'][1]==b
            assert sum(g['rows'] for g in gs)==b-a+1
            cursor=4
            for x,n,_ in sorted(s for g in gs for s in g['spans']):
                assert x>=cursor and n>0 and x+n<=v['source']['bytes']
                cursor=x+n
                totals[role]+=n
            groups[role]+=len(gs)
    assert floor==3240442 and set(groups.values())=={528}
    assert totals=={k:t['compressed'] for k,t in physical['totals'].items()}
    assert sum(totals.values())==980329792 and physical['references_bytes']==14687360
    prep=next_batch['phases'][1]
    assert prep['first_three_exact_body_bytes']==16738848 and prep['full_body_and_references_projection']==995017152
    assert prep['first_three_exact_part_ids']==[x['part_id'] for x in physical['parts'][:3]]
    assert metadata['prepared_numeric_values_opened']==metadata['raw_source_footer_opens']==metadata['raw_source_body_opens']==0
    assert next_batch['factor_calls']==next_batch['labels_effects']==0
    x=dict(status='D89_READBACK_PASS_METADATA_ONLY',pid=os.getpid(),full_scope=162,groups=5,first_group=28,
           first_full_month_rows=72520,full_month_all162_rows=419580,conditional_formal_denominator=79327674,
           retained_role_files=177*3,retained_lane_row_groups=sum(groups.values()),full_scope_body_opened=0,
           projected_typed_body_ceiling=980329792,first_three_projection_bytes=16738848)
    with (H/'readback.json').open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
    print(x,flush=True)

if __name__=='__main__':
    main()
