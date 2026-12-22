"""Metadata-only fixed historical fiscal sample selection."""
import hashlib
import io
import json
import os
import resource
from collections import Counter,defaultdict
from pathlib import Path

import numpy as np

H=Path(__file__).resolve().parent
N=H.parent
CTL=H.parents[2]/'中控/新中控接手_2026-12-01'
D104=N/'D_财报162全历史计算与存储排程准备_v104'
A66=N/'A_正式月度61网格与列式原型_v66/eligibility_axes.npz'
C109=N/'C_财报162首201001月独立预期_v109'
C102=N/'C_财报47余额增长事前独立预期_v102'
CTRL_FIRST=CTL/'财报162全历史资格轴与首月事前样本中控冻结_v1.json'
CTRL_2020=CTL/'财报47余额增长独立预期事前样本_v1.json'
SCHEDULE=D104/'monthly_schedule.json'
SOURCE=N/'D_财报162正式计算扩展排程_v89/fiscal162_sources.json'
BOOK=N/'B_财报162输出单位边界_v43/unit_mapping.json'
KNOWN={
    A66:'560038328d109fcfe489b55ec818b357917af1ea8d6e4c7f09a4f2a3518ac9f0',
    CTRL_FIRST:'4a520aa853f4cb9ae40b014ad0b62d929b6e173f5001f3b2cc646b849bdbb321',
    CTRL_2020:'fdd98fb4ac8dd0425ef43d542bb7c9cca77e49362a9a7de859534805110f4b10',
    SCHEDULE:'fbcee7355c37bf1e14ec08e7597a344697bcb9df71d1f3761ace7d6aa4cdb678',
    SOURCE:'31b9747100218a85e1dbb47a586242488d51dff884ea6fdcc30973132acb2034',
    BOOK:'e4770d4d92c29a7592190c6fbafbf0407848f925c4aad358d1833a43d94adcc2',
    C109/'CODE_READY.json':'3ecdd89433e42ff8632290245e82d15bb6339248862dd5c640c5f3ae5271a4b2',
    C102/'CODE_READY.json':'1cda676d3e430652179ec7fe8c1d28b16a85b5c3185018a689fef526cb741efc',
    C109/'actual_prepared/INPUT_CHECKPOINT.json':'130f353f7cfca6f513ed0e040b0cb46e5b6d67b4acbade68d050218468a422be',
    C102/'actual_prepared/INPUT_CHECKPOINT.json':'f0e1de41c5ba63c42f73bf172a1a5e5607dfb4ef88ab8a929ca862e41dc5ce38',
}
SEED='C110_FISCAL162_FORWARD_REUSABLE_ELIGIBLE_REFERENCE_PANEL_V1'
TIERS=('transition_uncertain','paired','unpaired')
QUOTAS=dict(zip(TIERS,(3,5,10),strict=True))
CONTROL={}
def sha(x):
    return hashlib.sha256(x).hexdigest()
def read(p):
    b=p.read_bytes()
    assert sha(b)==KNOWN[p],p
    CONTROL[str(p)]=dict(path=str(p),bytes=len(b),sha256=sha(b))
    return b
def load(p):
    return json.loads(read(p))
def write(name,value):
    with (H/name).open('x') as f:
        json.dump(value,f,ensure_ascii=False,indent=2)
        f.write('\n')
def priority(tier,native):
    return hashlib.sha256(f'{SEED}\x1f{tier}\x1fSHARADAR:{native}'.encode('utf-8')).digest(),native

def select(pools,wanted=18):
    assert set(pools)==set(TIERS) and len(set().union(*pools.values()))==sum(map(len,pools.values()))
    by_tier={t:sorted(pools[t],key=lambda n:priority(t,n))[:QUOTAS[t]] for t in TIERS}
    used=set().union(*map(set,by_tier.values()))
    others=set().union(*pools.values())-used
    fill=sorted(others,key=lambda n:priority('eligible_fill',n))[:max(0,wanted-len(used))]
    used.update(fill)
    return sorted(used),by_tier,fill

def keys_digest(natives,sources,period):
    # Same tab/LF sorted keys as the existing native bucket commit.
    h=hashlib.sha256()
    for sid in sorted(f'SHARADAR:{n}' for n in natives):
        for source in sources:
            h.update(f'{sid}\t{source}\t{period}\traw_exact\n'.encode())
    return h.hexdigest()

def packed(z,name,ids):
    return np.unpackbits(z[name],axis=1,bitorder='little')[:,:len(ids)].astype(bool)
def native_set(ids,mask):
    return {int(n) for n in ids[mask]}

def main():
    schedule=load(SCHEDULE)
    first,old=load(CTRL_FIRST),load(CTRL_2020)
    c109_ready,c102_ready=load(C109/'CODE_READY.json'),load(C102/'CODE_READY.json')
    c109_cp,c102_cp=load(C109/'actual_prepared/INPUT_CHECKPOINT.json'),load(C102/'actual_prepared/INPUT_CHECKPOINT.json')
    cards=load(SOURCE)['all_162_individual_rows']
    fields=load(BOOK)['sources']
    sources=sorted(c['source_id'] for c in cards)
    assert len(set(sources))==len(sources)==162 and set(sources)==set(fields)
    assert all(fields[c['source_id']]['parameters']==c['source_parameters'] and c['project_version']==fields[c['source_id']]['project_version']
               for c in cards)
    assert first['first_period']=='201001' and old['period']=='202012'
    assert sorted(c109_ready['targets'])==sorted(f'SHARADAR:{n}' for n in first['sample_native_ids'])
    assert old['native_ids']==c102_ready['sample']['native_ids']
    pins=c109_ready['pins']
    assert pins==c102_ready['inputs'] and len(pins)==709 and len({x['path'] for x in pins})==709
    assert sum(x['bytes'] for x in pins)==350760923
    assert set(c109_cp['numeric_fields'])==set(c102_cp['numeric_fields'])
    assert len(c109_cp['numeric_fields'])==30
    lock={'201001':(first['sample_native_ids'],first['first_decision_at'],'C109'),
          '202012':(old['native_ids'],old['signal_at'],'C102+B96+B107+C104+C105')}
    rows=[]
    visits=defaultdict(list)
    census=Counter()
    for check_pools,expected in [
         ({'transition_uncertain':{1},'paired':set(),'unpaired':set(range(2,40))},18),
         ({'transition_uncertain':set(),'paired':set(),'unpaired':{2,3}},2),
         ({t:set() for t in TIERS},0)]:
        chosen,assigned,fill=select(check_pools)
        assert len(chosen)==len(set(chosen))==expected and set(chosen)<=set().union(*check_pools.values())
        assert chosen==select({k:set(reversed(sorted(v))) for k,v in reversed(tuple(check_pools.items()))})[0]
    with np.load(io.BytesIO(read(A66)),allow_pickle=False) as z:
        ids=z['ids']
        months=z['periods'].tolist()
        el,unk,paired,transition=(packed(z,'next_session_'+key,ids) for key in
                                   ('eligible','unknown','paired','transition'))
        assert len(ids)==len(set(ids))==21052 and len(months)==len(set(months))==192
        assert not np.any(el&unk)
        assert months==[m['period'] for m in schedule['months']]
        for i,m in enumerate(schedule['months']):
            period=m['period']
            elig=native_set(ids,el[i])
            known_unknown=native_set(ids,unk[i])
            group={'transition_uncertain':native_set(ids,el[i]&transition[i]),
                   'paired':native_set(ids,el[i]&~transition[i]&paired[i]),
                   'unpaired':native_set(ids,el[i]&~transition[i]&~paired[i])}
            assert len(elig)==m['eligible_natives'] and len(known_unknown)==m['unknown_outside_required_axis']
            assert len(group['transition_uncertain'])==m['included_transition_uncertain']
            if period in lock:
                oldsample,clock,origin=lock[period]
                chosen=sorted(oldsample)
                assert clock==m['decision_at']
                by_tier={t:[n for n in chosen if n in group[t]] for t in TIERS}
                fill=[]
                selection='LOCKED_'+origin
            else:
                chosen,by_tier,fill=select(group)
                selection='PROPOSED_HASH_FIXED_RANK'
            assert set(chosen)<=elig and not set(chosen)&known_unknown
            assert len(chosen)==len(set(chosen))==min(18,len(elig))
            for n in chosen:
                visits[n].append(period)
            facts={t:sum(n in group[t] for n in chosen) for t in TIERS}
            census.update(facts)
            rows.append(dict(period=period,score=m['decision_at'],full_eligible_natives=len(elig),
                full_unknown_excluded=len(known_unknown),full_scope_keys=m['total_keys'],
                candidate_counts={t:len(group[t]) for t in TIERS},chosen_counts=facts,selected_by_initial_quota=by_tier,
                shortage={t:max(0,QUOTAS[t]-len(group[t])) for t in TIERS},
                fill_native_ids=fill,sample_native_ids=chosen,selection=selection,
                requested=18,no_eligible_available=len(chosen)==0,
                sample_keys=len(chosen)*len(sources),key_sha256=keys_digest(chosen,sources,period)))
    assert sum(a['full_eligible_natives'] for a in rows)==schedule['security_months']==489677
    assert sum(a['full_scope_keys'] for a in rows)==schedule['keys']==79327674
    union=set(visits)
    existing={int(x) for pr in lock.values() for x in pr[0]}
    assert existing<=union
    hist=Counter(len(t) for t in visits.values())
    per_group=Counter(c['group'] for c in cards)
    total_keys=sum(m['sample_keys'] for m in rows)
    report_rates=[(c109_cp['selected_rows']/18,c109_cp['sample_rows']['bytes']/18),
                  (c102_cp['selected_report_rows']/18,c102_cp['sample_rows']['bytes']/18)]
    planned_rows=round(max(x[0] for x in report_rates)*len(union))
    planned_bytes=round(max(x[1] for x in report_rates)*len(union))
    quote=dict(status='PROSPECTIVE_ONE_PASS_NO_PAYLOAD_RELEASE',
          union_natives=len(union),existing_owned_native_count=len(existing),
          new_only_native_count=len(union-existing),hourly_or_daily=False,
          body=dict(objects=len(pins),exact_encoded_bytes=sum(x['bytes'] for x in pins),passes=1,
                expected_cumulative_arrow_projection_bytes=1071692107,
                release_required=True,original_table_reads=0),
          forecast=dict(reference_sample_basis=report_rates,selected_rows_point=planned_rows,
               compressed_row_bytes_point=planned_bytes,
               selected_rows_stress=planned_rows*4,compressed_row_bytes_stress=planned_bytes*4,
               meaning='extrapolation from two owned 18-native carriers, not a coverage expectation or measured throughput'),
          caps_proposed=dict(rss_bytes=2<<30,threads=2,output_bytes=128<<20,control_bytes=64<<20,reserve_bytes=8<<30),
          selected_physical_key=['prepared_snapshot','part_id','parquet_physical_ordinal'],
          already_owned_candidate_carriers=[
              dict(cases='201001 same 18',input=c109_cp['sample_rows'],reference=c109_cp['reference']),
              dict(cases='202012 same 18',input=c102_cp['sample_rows'],reference=c102_cp['reference'])])
    write('monthly_sample_schedule.json',dict(status='PROPOSED_192_MONTHS_UNEXPOSED_TO_OUTCOMES',
         seed=SEED,rank_message='seed [US] tier [US] SHARADAR:native as UTF-8; lexicographic digest then integer native',
         quotas=QUOTAS,tier_policy='eligible first; transition before paired/unpaired, mutually exclusive',
         reuse='no month in ranking token; choose again on each month’s eligible and evidence bitmap',
         key_schema=['security_id','source_id','period_id','component_id'],source_count=162,source_ids=sources,
         group_counts=per_group,months=rows,rollup=dict(months=len(rows),sample_security_months=sum(len(m['sample_native_ids']) for m in rows),
          sample_keys=total_keys,holdout_policy='none; this is predeclared arithmetic validation only',full_scope_keys=79327674,
          selected_evidence_counts=census,months_using_fill=sum(bool(m['fill_native_ids']) for m in rows),
          short_months=[m['period'] for m in rows if len(m['sample_native_ids'])<18],
          zero_eligible_months=[m['period'] for m in rows if m['no_eligible_available']],unique_natives=len(union))))
    write('carrier_read_plan.json',quote|dict(authority_input_pins=pins,
        union_native_ids=sorted(union),known_existing_native_ids=sorted(existing),
        new_native_ids=sorted(union-existing),reuse_months_by_native={n:m for n,m in sorted(visits.items())},
        reuse_count_histogram=hist,financial_or_producer_payload_reads=0))
    write('native_execution.json',dict(status='PUBLIC_CONTROL_ONLY',pid=os.getpid(),plan_months=192,
          sample_keys=total_keys,union_natives=len(union),control_pins=list(CONTROL.values()),
          logical_control_bytes=sum(x['bytes'] for x in CONTROL.values()),
          rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
          artificial_selection_checks=3,prepared_body_reads=0,owned_carrier_body_reads=0,production_value_reads=0,effects=False))
    print(f'C110_PASS pid={os.getpid()} months=192 keys={total_keys} union={len(union)} new={len(union-existing)}',flush=True)

if __name__=='__main__':
    main()
