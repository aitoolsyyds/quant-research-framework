"""Aggregate only frozen D84 output/control metadata. No provider or factor imports."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
B=H.parent
D84=B/'D_History2四锚点32键实际试点_v84'
D83=B/'D_History2四锚点生产接入_v83'
D81=B/'D_历史供给依赖门修复_v81'
C68=B/'C_A64历史排名滞后时点修复_v68'
D38=B/'D_历史截面均秩与RD两项共享上下文_v38'
D24=B/'D_收入研发真实计算runner_v24'
C21=B/'C_V21收入研发cohort独立语义与人工答案_v1'
V21=B/'D_余七项核心与总体方案_v21'
V23=B/'D_收入研发实现数值合同_v23'


def read(p,ref=None):
    b=p.read_bytes()
    q=dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
    if ref is not None: assert q==ref,p
    return b,q


def meta(p,want=None):
    b,q=read(p,want)
    return json.loads(b),q


def pinned(q):
    return meta(Path(q['path']),q)[0]


def source_line(name,bindings,groups):
    f=next(t for t in bindings if Path(t['path']).name==name)
    raw=read(Path(f['path']),f)[0].decode().splitlines()
    return dict(pin=f,line_ranges=[dict(first=a,last=b,original_lines=raw[a-1:b]) for a,b in groups])


def main():
    m,mp=meta(D84/'delivery_manifest.json')
    assert mp['sha256']=='abe711cdb4485d024cef48350e4c6cb332e921044acfc3dedd4cb52851da6934'
    snap=pinned(m['pre_kernel_input_snapshot'])
    report=pinned(m['linked_results'])
    rback=pinned(m['readback'])
    plan=pinned(m['immutable_source_plan'])
    rank=[];rd=[];rows=[];reason=Counter();targets={}
    for p in m['linked_parts']:
        obj=pinned(p)
        for r in obj['rows']:
            source=r['source_id'].split(':')[-1]
            assert r['value_status']=='HELD' and r['raw_value'] is None
            why=r['reason']; reason[why]+=1
            v=r['diagnostic']
            locators=set(obj['shared_input_locators'][r['shared_locator_set']])|set(r['input_locators'])
            ranks=v.get('ranks',[])
            known=sum(x is not None for x in ranks)
            rows.append(dict(period=r['period_id'],source=source,native=r['security_id'],reason=why,
                 historical_rank_slots_usable=known if source=='MeanRankRevGrowth' else None,
                 all5_historical_ranks_proven=(known==5) if source=='MeanRankRevGrowth' else None,
                 post_hold_diagnostic=v,input_locator_count=len(locators),
                 target_history_also_unproved=why=='HELD_UNPROVED_ARY_HISTORY' if source=='RDAbility' else None,
                 note=('A missing historical target rank cannot by itself distinguish target absence, '
                       'eligibility outside this historical pool or field rejection.') if source=='MeanRankRevGrowth' and known<5 else None))
            if source=='RDAbility' and 'annual_cohort' in v:
                targets.setdefault((r['period_id'],v['annual_cohort']),[]).append(r['security_id'])
    assert len(rows)==32 and reason==rback['reason_counts']
    totals={};cohort_summary={}
    for group,entries in report['reference_node_accounting'].items():
        period,prefix,ver,source=group.split(':')
        assert (prefix,ver)==('OSAP','2026.10')
        before=Counter();cases=Counter()
        for node,x in entries.items():
            proof=snap['own_node_scope'][node]
            assert x['node_qualification']==proof['complete_reference_census']
            axes=x['node_qualification']
            before.update(axes)
            if source=='MeanRankRevGrowth':
                assert sum(x['rank_cases'].values())==axes['ELIGIBLE']==x['reference_eligible']
                cases.update(x['rank_cases'])
                lag=snap['own_node_scope'][x['lag']]['node']['asof_at']
                rank.append(dict(anchor=period,rank_node=node,own_lag=x['lag'],
                     rank_asof=proof['node']['asof_at'],own_lag_asof=lag,roster=axes,
                     usable=x['rank_cases'].get('FINITE_RANK_INPUT',0),known_formula_nonusable=x['rank_cases'].get('SOURCE_NULL',0),
                     financial_or_carrier_unresolved=x['rank_cases'].get('HELD',0),allpool_unknown_is_a_distinct_census_lane=True))
            else:
                assert source=='RDAbility' and x['rd_reference_eligible']==axes['ELIGIBLE']
                cohort=node.split(':')[1]
                t=proof['prior_provider_carrier_availability']
                assert sum(t.values())==axes['ELIGIBLE']
                rd.append(dict(anchor=period,cohort=cohort,asof=proof['node']['asof_at'],roster=axes,
                     producer_cohort_state=x['cohort_state'],reached_for_targets=targets[period,cohort],
                     D82_carrier_only=dict(t),D84_complete_intensity_census=None,D84_first_blocking_native=None,
                     meaning='The full reference membership was declared. The RD loop returned on its first blocking case; D82 carrier counts do not establish positive intensity or cohort entry.'))
        if source=='MeanRankRevGrowth': totals[period]=dict(roster_slots=before,eligible_outcome_slots=cases)
        else:cohort_summary[period]=dict(queried_cohort_nodes=len(entries),roster_slots=before,cohort_reasons=dict(Counter(x['cohort_state'] for x in entries.values())))
    assert len(rank)==20 and len(rd)==7
    usable=Counter()
    for t in totals.values():usable.update(t['eligible_outcome_slots'])
    qualifications=Counter()
    for t in totals.values():qualifications.update(t['roster_slots'])
    rank_targets=Counter(x['historical_rank_slots_usable'] for x in rows if x['source']=='MeanRankRevGrowth')
    assert sum(rank_targets.values())==16
    b,p=meta(C21/'input_bindings.json')
    definition=dict(
        original_osap=[source_line(n,b['files'],ranges) for n,ranges in (
          ('MeanRankRevGrowth.py',[(36,62),(68,83)]),('RDAbility.py',[(301,319),(366,405),(436,458)]),
          ('CompustatAnnual.py',[(102,107),(236,246)]))],
        local_project_controls=[read(q)[1] for q in (V21/'cohort_contract.json',V23/'implementation_contract.json',
           D83/'history2.py',D81/'history_provider.py',C68/'adapter.py',D38/'component.py',D24/'predictors.py')],
        source_binding=p)
    main_record=dict(status='D85_READONLY_DIAGNOSIS_NO_REPLAY',
       frozen_D84=mp,frozen_D84_linked_anchors=m['linked_parts'],frozen_D84_result=m['linked_results'],
       frozen_32_strict_status='HELD',reason_counts=reason,targets=rows,
       mean_rank_by_node=rank,mean_rank_by_anchor=totals,mean_rank_20_node_totals=dict(roster_positions=qualifications,
          eligible_field_case_positions=usable,target_usable_rank_slot_histogram=rank_targets),
       rd_by_cohort=rd,rd_by_anchor=cohort_summary,definitions=definition,
       no_g5_D22_prepared_inputs_or_formula_execution=True)
    with (H/'diagnosis.json').open('x') as f:json.dump(main_record,f,ensure_ascii=False,indent=2);f.write('\n')
    print(main_record['status'],len(rows),len(rank),len(rd),dict(usable),dict(qualifications),dict(rank_targets),flush=True)


if __name__=='__main__':
    main()
