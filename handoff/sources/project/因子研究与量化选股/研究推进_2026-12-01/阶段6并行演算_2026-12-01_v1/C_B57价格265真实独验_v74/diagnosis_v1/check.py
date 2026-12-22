"""Resolve observed deviations against exact published math and owned checkpoints."""
from collections import Counter
from fractions import Fraction
import gzip
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import resource
import sys
import time

H=Path(__file__).resolve().parent
C=H.parent
N=C.parent
Q=N.parents[1]
E=C/'actual_run1'
SOURCE=Q/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input'
B57=N/'B_PRICE265跨日期真实计算试点_v57'
HELD_KEY=('TALIB::SORTINO','2018-01-31','SHARADAR:113619','outReal')
DOJI='TALIB::CDLDOJI'
READS=[]


def read(path,sha=None):
    assert path not in {Path(r['path']) for r in READS}
    b=path.read_bytes()
    h=sha256(b).hexdigest()
    READS.append(dict(path=str(path),bytes=len(b),sha256=h))
    assert sha is None or sha==h,path
    return b


def wire(p):
    return json.loads(read(p))


def main():
    start=time.monotonic()
    manifest=json.loads(read(C/'expectations_freeze.json','a35f4220d5e6d1cbc9bbcbf63fd50d42663eda4d389c0dae131ee01f0f8febea'))
    first=wire(C/'compare_run1/result.json')
    differences=[json.loads(r) for r in read(C/'compare_run1/differences.jsonl').splitlines()]
    assert first['exit_code']==2 and first['counts']['keys']==5056
    assert first['discrepancies']=={'literal':9,'status':1} and len(differences)==10
    assert first['states']=={'FINITE':3612,'HELD':1,'SOURCE_NULL':1443}
    pins=manifest['expectations']
    def own(name):
        p=pins[name]
        b=read(E/name,p['sha256'])
        assert len(b)==p['bytes']
        return b
    rules=json.loads(own('scope_and_rules.json'))
    def records(name):
        with gzip.GzipFile(fileobj=BytesIO(own(name))) as z:
            yield from map(json.loads,z)
    by_key={}
    early=Counter()
    for row in records('expected_keys.jsonl.gz'):
        key=tuple(row['key'])
        if row['early_reason']=='BEFORE_REGISTERED_SEED':
            assert row['allowed_states']==['SOURCE_NULL'] and not row['leaves'] and row['latest_input_available_at'] is None
            assert key[1]<row['seed']
            early[key[1]]+=1
        if key[0]==DOJI or key==HELD_KEY:
            by_key[key]=row
    assert early=={'2010-01-29':424}
    b57=json.loads(read(B57/'delivery_manifest.json','fd83b7ded6437297f1606493081e9ab5e19484ed9ae9f47648c23f2f35616487'))
    members={r['relative_path']:r for r in b57['files']}
    verify=json.loads(read(B57/'commit_verification.json',members['commit_verification.json']['sha256']))
    assert verify['preseed_nulls']==sum(early.values()) and verify['status_by_period']==first['by_period']
    assert verify['reason_counter']['HELD_NONFINITE_OR_UNSUPPORTED_SCALAR']==verify['states']['HELD']==1
    setting=read(N/'A_OHLCV与递归组件_v3/source_reference.c','fd4aa1bc529dbd2412d19879f4078622b82553a0b72b8376043f0cfc1fa2f6aa').decode()
    doji_source=read(SOURCE/'cdldoji/cdldoji.c','dd567700528e2b011004eec22e9ea6a11bf021d93ac6d2c67c3c25d281d4880b').decode()
    assert '#define BodyDoji_rangeType 1' in setting and '#define BodyDoji_avgPeriod 10' in setting and '#define BodyDoji_factor 0.1' in setting
    assert 'startIdx - BodyDoji_avgPeriod' in doji_source and 'outInteger[outIdx++] = 100' in doji_source
    sortino_source=read(SOURCE/'sortino/sortino.c','97f5b79f4408bd97ea743fe025be7aca05dd0f294272d282695223a3d9ca19be').decode()
    assert 'if( windowBelow == 0 )' in sortino_source and 'excess = (double)windowAbove;' in sortino_source
    necessary={}
    for e in by_key.values():
        for field,ranges in e['leaves'].items():
            for lo,hi in ranges:
                for i in range(lo,hi+1):
                    necessary.setdefault((e['native_security_id'],i),set()).add(field)
    values={}
    for pid,i,r in records('independent_inputs.jsonl.gz'):
        if (pid,i) not in necessary:continue
        for field in necessary[pid,i]:
            state,v=r['leaf'][field]
            assert state=='VALID' and type(v)is float
            values[pid,i,field]=Fraction.from_float(v)
    assert len(values)==sum(map(len,necessary.values()))
    keyed_diff={tuple(x['key']):x['issues'] for x in differences}
    assert len(keyed_diff)==10
    doji=[]
    for key,row in sorted(by_key.items()):
        if key[0]!=DOJI:continue
        pid=row['native_security_id']
        t=row['leaves']['open'][0][0]
        assert row['leaves']['high']==row['leaves']['low']==[[t-10,t-1]]
        body=abs(values[pid,t,'open']-values[pid,t,'close'])
        ranges=sum((values[pid,i,'high']-values[pid,i,'low'] for i in range(t-10,t)),Fraction(0))
        old_answer=int(row['raw_expected']['exact'])
        assert old_answer==100*(10*body<=ranges)
        right_answer=100*(100*body<=ranges)
        if key in keyed_diff:
            diff=keyed_diff[key]
            assert len(diff)==1 and diff[0][0]=='literal' and diff[0][1]['exact']==str(old_answer)
            observed=diff[0][2]
        else:
            # All 5056 keys were visited. The initial comparator emits every
            # mismatch, so the missing diff on this literal establishes equality.
            observed=old_answer
        doji.append(dict(key=key,body=str(body),threshold=str(ranges/100),first_oracle=old_answer,
                         corrected_oracle=right_answer,candidate_committed=observed,match=right_answer==observed))
    assert len(doji)==16
    e=by_key[HELD_KEY]
    assert e['parameters']==dict(optInTimePeriod=20,optInMAR=0.,optInAnnualization=252.)
    [(lo,hi)]=e['leaves']['close']
    close=[values[e['native_security_id'],i,'close'] for i in range(lo,hi+1)]
    assert len(close)==21 and all(v>0 for v in close)
    changes=[(b-a)/a for a,b in zip(close,close[1:])]
    below=sum(x<0 for x in changes);above=sum(x>0 for x in changes)
    assert below==0 and above>0
    assert keyed_diff[HELD_KEY]==[['status',['FINITE','SOURCE_NULL'],'HELD']]
    rows=dict(status='PASS_PRECISE_DIFFERENCE_EXPLANATION' if all(x['match'] for x in doji) else 'UNRESOLVED_DOJI_DIFFERENCE',
              first_comparison_exit=2, first_difference_count=len(differences), first_oracle_sha=manifest['prepare']['sha256'],
              doji=doji,doji_first_oracle_missing_factor='0.1',doji_corrected_integer_matches=sum(x['match'] for x in doji),
              explained_original_value_mismatches=sum(x['candidate_committed']!=x['first_oracle'] and x['match'] for x in doji),
              sortino=dict(key=HELD_KEY,required_close_slots=len(close),returns=len(changes),below_MAR=below,above_MAR=above,at_MAR=len(changes)-below-above,
                           exact_squared_downside_sum='0',source_branch='POSITIVE_INFINITY',contract_state='HELD',raw=None,
                           reason='HELD_NONFINITE_OR_UNSUPPORTED_SCALAR',
                           reason_basis='Exact one HELD in full keyed C74 compare and exact one HELD/nonfinite reason in bound B57 aggregate publication verification'),
              registered_preseed_NULL=dict(early), registered_preseed_no_physical_leaf=True,
              explained_without_reopening_result_parts=True, producer_result_opens=0, price_payload_reopens=0, old_result_opens=0,
              numeric_after_diagnosis=dict(matched=197+sum(x['match'] for x in doji),compared=213),
              reads=READS,pid=os.getpid(),seconds=time.monotonic()-start,
              rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    with (H/'result.json').open('x') as f:
        json.dump(rows,f,indent=2,ensure_ascii=False);f.write('\n')
    print(json.dumps({k:rows[k] for k in ('pid','status','doji_corrected_integer_matches','explained_original_value_mismatches','sortino','registered_preseed_NULL','numeric_after_diagnosis')},ensure_ascii=False),flush=True)
    return 0 if rows['status'].startswith('PASS') else 2


if __name__=='__main__':
    sys.exit(main())
