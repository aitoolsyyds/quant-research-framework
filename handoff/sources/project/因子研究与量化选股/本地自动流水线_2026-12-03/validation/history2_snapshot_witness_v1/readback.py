"""Independently check the witness artifacts using the saved files only."""
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent/'actual_v1'
ABSENT='SNAPSHOT_NO_ARY_CANDIDATE_VISIBLE_IN_ROLE_WINDOW'
VISIBLE='VISIBLE_ARY_CANDIDATE_IN_ROLE_WINDOW'
UNKNOWN='UNKNOWN_POTENTIAL_CANDIDATE_OR_WINDOW'
DETAIL_PRESENT='VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION'
DETAIL_UNKNOWN='POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK'
LATE='VERIFIED_MODEL_CLOCK_AFTER_NODE'
OUTSIDE='KNOWN_REPORTPERIOD_OUTSIDE_ROLE_WINDOW'
CROSS='DIFFERENT_DECODED_NATIVE_NOT_ADOPTED_MATCH'


def rows(name):
    with gzip.open(HERE/name,'rt',encoding='utf-8') as f:
        yield from map(json.loads,f)


def validate_groups(rec):
    groups=rec['group_counts']
    detail=rec['evidence']
    examples=rec['exclusion_examples']
    assert rec['scope']=='FIXED_PURCHASED_SNAPSHOT_ONLY' and rec['actual_publication'] is None
    assert set(groups)==set(detail)|set(examples)
    assert all(groups[k]==len(xs) for k,xs in detail.items())
    assert all(min(groups[k],2)==len(xs) for k,xs in examples.items())
    assert rec['status']==(UNKNOWN if DETAIL_UNKNOWN in groups else VISIBLE if DETAIL_PRESENT in groups else ABSENT)
    cutoff=datetime.fromisoformat(rec['model_asof'])
    lo,hi=rec['months']
    for reason, rs in (detail|examples).items():
        for x in rs:
            rp=x['reportperiod']
            dt=datetime.fromisoformat(x['model_clock']) if x['model_clock'] else None
            assert x['ordinal']>=0 and len(x['part'])==32
            if reason==LATE:
                assert dt>cutoff
            if reason==OUTSIDE:
                assert not lo<=rp[:7]<=hi
            if reason==CROSS:
                assert x['decoded_native'] not in (None,rec['native'])
            if reason==DETAIL_PRESENT:
                assert lo<=rp[:7]<=hi and dt<=cutoff and x['binding']=='BOUND_CANDIDATE_CLOCKED'
                assert x['decoded_native']==rec['native']


def main():
    a=json.loads((HERE/'result.json').read_bytes())
    look={}
    for r in rows('witnesses.jsonl.gz'):
        validate_groups(r)
        key=r['witness_id']
        assert key=='|'.join(r[k] for k in ('native','node','role')) and key not in look
        look[key]=tuple(r[k] for k in ('native','node','status','model_asof'))
    assert len(look)==sum(v['n'] for v in a['unique_witness_counts'])
    for x in a['target_cases']:
        w=look[x['witness']]
        assert w[:3]==(x['native'],'HISTORY:201001',ABSENT)
    assert {r['native'] for r in a['target_cases']}=={'SHARADAR:116023','SHARADAR:190908'}
    counts=Counter()
    keys=set()
    for r in rows('rank_2630.jsonl.gz'):
        key=(r['rank_node'],r['native'])
        assert key not in keys
        keys.add(key)
        ca,la=(look[r[k]['witness']] for k in ('current','lag'))
        assert ca[0]==la[0]==r['native'] and ca[1]==r['rank_node'] and la[3]<ca[3]
        for l in ('current','lag'):
            d=r[l]
            old=d['old']['blocker']
            assert d['status']==look[d['witness']][2]
            counts[(l,old or 'UNBLOCKED',d['status'])]+=1
    assert len(keys)==2630 and sum(counts.values())==5260
    assert counts=={(x['leg'],x['old'],x['witness']):x['n'] for x in a['rank_legs_by_old_and_witness']}
    by=defaultdict(Counter)
    old_rd=Counter()
    pairs=set()
    for r in rows('rd_cohorts.jsonl.gz'):
        assert look[r['witness']][:3]==(r['native'],r['cohort'],r['status'])
        xy=(r['cohort'],r['native'])
        assert xy not in pairs
        pairs.add(xy)
        by[r['cohort']][r['status']]+=1
        if r['old'].get('strict_gate'):
            old_rd[(r['old']['strict_gate'],r['status'])]+=1
    assert dict(by)==a['rd_eligible_members_by_cohort'] and len(pairs)==31908
    assert old_rd=={('HELD_UNKNOWN_RD_COHORT',ABSENT):645,('HELD_UNKNOWN_RD_QUANTILE_POOL',VISIBLE):4}
    rd_sample_counts=Counter(x['status'] for x in a['rd_samples'])
    rd_samples_outside_cohort_pool=[]
    for r in a['rd_samples']:
        assert look[r['witness']][:3]==(r['native'],r['cohort'],r['status'])
        if (r['cohort'],r['native']) not in pairs:
            rd_samples_outside_cohort_pool.append({k:r[k] for k in ('native','cohort')})
    assert len(a['rd_samples'])==22 and sum(rd_sample_counts.values())==22
    ledger=json.loads((HERE/'read_ledger.json').read_bytes())
    assert len(ledger)==len({x['path'] for x in ledger})==a['evidence_objects']
    assert sum(x['bytes'] for x in ledger)==a['evidence_io_bytes']
    assert not any(x['path'].endswith('.parquet') for x in ledger)
    result=dict(status='INDEPENDENT_ARTIFACT_READBACK_PASS',pid=__import__('os').getpid(),
                source_or_shared_body_reads_by_readback=0,witness_rows=len(look),
                rank_records=len(keys),rank_legs=sum(counts.values()),rd_complete_eligible_member_positions=len(pairs),
                rd_sample_counts=dict(rd_sample_counts),rd_samples_outside_cohort_pool=rd_samples_outside_cohort_pool,
                rd_old_strict_gate_counts=[dict(gate=k[0],coverage=k[1],n=v) for k,v in sorted(old_rd.items())],
                witnessed_file_sha={name:hashlib.sha256((HERE/name).read_bytes()).hexdigest()
                                    for name in ('witnesses.jsonl.gz','rank_2630.jsonl.gz','rd_cohorts.jsonl.gz','result.json','read_ledger.json')})
    print(json.dumps(result,ensure_ascii=False,indent=2,sort_keys=True))


if __name__=='__main__':
    main()
