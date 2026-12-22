"""Read only accepted target-state artifacts and receipts, never market inputs."""
from pathlib import Path
import json,hashlib,gzip
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(ref):assert pin(ref['path'])==ref;return Path(ref['path'])
def save(p,d):
 with p.open('x')as f:json.dump(d,f,ensure_ascii=False,indent=2)
 return pin(p)
def main():
 rootpath=BASE/'fam_calendar_lag_smoke100_recheck_v2/ROOT_ACCEPTANCE.json';root=doc(rootpath)
 assert root['targets']==100 and root['null_candidates']==14 and root['pending_reference_return_policy']==86 and root['original_compute_reused']is True
 check=doc(checked(root['check']));expected=doc(checked(check['expected']))
 excluded={(r['native'],r['month'])for r in expected['cases']};assert len(excluded)==100 and all(n%64==0 for n,t in excluded)
 got=set()
 with gzip.open(checked(check['output']),'rt')as f:
  for line in f:
   r=json.loads(line);key=r['native'],r['month'];assert key not in got;got.add(key)
 assert got==excluded
 for ref in root['native_exits'].values():
  e=doc(checked(ref));assert e['native_exit']==0 and e['reason']is None
 ownpath=BASE/'fam_pre_rank_full_collection_v1/FINAL_ROOT_ACCEPTANCE.json';own=doc(ownpath);assert own['counts']['PASS']==328361
 keydir=HERE/'keys';keydir.mkdir();batches=[];seen=set();inputs=[];perbucket=[]
 for rec in sorted(own['records'],key=lambda r:r['bucket']):
  bucket=rec['bucket'];targets=[];source=checked(rec['candidates']);inputs.append(rec['candidates']);passes=0
  with gzip.open(source,'rt')as f:
   for line in f:
    r=json.loads(line)
    if r['pre_filter_decision']!='PASS':continue
    assert r['factor_state_candidate']=='PENDING_REFERENCE'and r['native']%64==bucket
    key=r['native'],r['month'];assert key not in seen;seen.add(key);passes+=1
    if key not in excluded:targets.append(key)
  targets.sort(key=lambda k:(k[1],k[0]))
  for index,start in enumerate(range(0,len(targets),1000)):
   keys=targets[start:start+1000];task=f'fam.calendar.lag.b{bucket:02d}.batch{index:02d}'
   ref=save(keydir/(task+'.json'),dict(task=task,bucket=bucket,order='month_native',keys=keys,count=len(keys),selection='ALL_CURRENT_OWN_PASS_EXCEPT_PINNED100_SMOKE_KEYS',formula_result_based_selection=False))
   batches.append(dict(task=task,bucket=bucket,index=index,count=len(keys),keys=ref))
  perbucket.append(dict(bucket=bucket,own_pass=passes,excluded=passes-len(targets),remaining=len(targets)))
 assert excluded<=seen and len(seen)==328361 and len(seen-excluded)==sum(b['count']for b in batches)==328261
 assert len(perbucket)==64 and sum(r['excluded']for r in perbucket)==100
 plan=dict(status='PRESPECIFIED_DISJOINT_REMAINING_TARGET_KEYS_NOT_STARTED',total_own_pass=328361,reused_smoke_keys=100,remaining=328261,bucket_count=64,batch_count=len(batches),batch_cap=1000,per_bucket=perbucket,batches=batches,excluded_keys=sorted(excluded,key=lambda k:(k[1],k[0])),exclusion_evidence=dict(root=pin(rootpath),check=root['check'],expected=check['expected'],candidate=check['output'],native_exits=root['native_exits']),own_root=pin(ownpath),own_candidates=inputs,resource=dict(rss_cap=1<<30,threads=2,phase_time_cap_seconds=7200,phase_log_cap_bytes=16<<20,parallel_native_phases=1),independent_validation='All remaining keys, all five calendar lag states and aggregate against pre-gate-frozen independent typed-clock oracle. ROOT source-binding sample remains separate.',sample_plan='Exhaustive state comparison over prespecified disjoint keys, no result-based selection. Additional ROOT raw-source sample selection not claimed by this program.',repeated_reads='Each batch re-verifies and rereads same bucket own/fact/prefix/extension; bytes/opens must be recorded per batch; no cross-batch payload caching assumed.',formal_credit=0,final_factor_certified=False)
 save(HERE/'PLAN.json',plan)
 print(json.dumps(dict(batches=len(batches),remaining=328261,excluded=100,buckets=64)))
if __name__=='__main__':main()
