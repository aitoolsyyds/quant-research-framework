"""Read-only native exit/artifact evidence, reusing original candidate checker."""
from pathlib import Path
from collections import Counter
import json,gzip,hashlib
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momrev_own_null_scope_v2';FIRST=G/'momrev_own_null_execution_v1';TASK0='momrev.own.null.bucket00.batch00'
def need(v,m):
 if not v:raise ValueError(m)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):need(pin(r['path'])==r,'PIN_DRIFT:'+r['path']);return Path(r['path'])
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2)
 return pin(p)
def rows(ref):
 with gzip.open(checked(ref),'rt')as f:
  for s in f:yield json.loads(s)
def task(bucket,batch=None):return f'momrev.own.null.bucket{bucket:02d}.'+('prepare'if batch is None else f'batch{batch:02d}')
def native(root,taskname,phase):
 p=root/'native'/taskname;ep=p/(phase+'.exit.json');lp=p/(phase+'.launch.json');e,l=doc(ep),doc(lp)
 need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None,'NATIVE_NOT_PASSED')
 need(e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'NATIVE_IDENTITY_RESOURCE')
 need(l['argv'][-3:]==[str(root/'recover.py'),phase,taskname],'NATIVE_ARGV')
 return dict(exit=pin(ep),launch=pin(lp),pid=e['pid'])
def prepared(bucket,plan):
 root=C/'runs'/f'bucket_{bucket:02d}';p=root/'PREPARED_BUCKET.json';d=doc(p)
 need(d['source_plan']==plan and d['keys']==plan['keys']and len(d['batches'])==len(plan['batch_counts']),'PREPARED_BUCKET_SCOPE')
 refs=[pin(p)]
 for i,(ref,n)in enumerate(zip(d['batches'],plan['batch_counts'],strict=True)):
  pp=checked(ref);need(pp==root/f'batch_{i:02d}/PREPARED.json','PREPARED_BATCH_PATH');v=doc(pp)
  need(v['bucket']==bucket and v['keys']==n and v['release']==pin(C/'RELEASE.json')and v['input_ready']==plan['input_ready']and v['own_expected']==plan['own_expected'],'PREPARED_BATCH_SCOPE_OR_RELEASE')
  checked(v['inputs']);refs.extend([ref,v['inputs']])
 return dict(keys=d['keys'],artifacts=refs)
def phase_artifact(bucket,batch,phase):
 root=C/'runs'/f'bucket_{bucket:02d}'
 return root/('PREPARED_BUCKET.json'if phase=='prepare'else f"batch_{batch:02d}/"+{'expected':'EXPECTED_READY.json','produce':'PRODUCED.json','check':'CHECK.json'}[phase])
def batch(bucket,index,n):
 folder=C/'runs'/f'bucket_{bucket:02d}/batch_{index:02d}';p=doc(folder/'PREPARED.json');w=doc(folder/'EXPECTED_READY.json');r=doc(folder/'PRODUCED.json');check=doc(folder/'CHECK.json')
 need(w['inputs']==p['inputs']and r['expected_ready']==pin(folder/'EXPECTED_READY.json'),'BATCH_CHAIN')
 need(check['keys']==p['keys']==n and n<=1000 and check['full_key_state_comparison']is True and check['finite_arithmetic_cases']==check['formal_credit']==0 and check['all_keys_independent_arithmetic']is False and check['final_factor_certified']is False,'BATCH_CHECK_SCOPE')
 counts=Counter();seen=set()
 for b,actual,expected in zip(rows(p['inputs']),rows(r['output']),rows(w['expected']),strict=True):
  k=actual['native'],actual['month'];need(actual==expected and k==(b['native'],b['month'])and k not in seen and k[0]%64==bucket,'EXACT_BATCH_KEY_STATE_METADATA');seen.add(k)
  need(len(b['points'])==31 and [z['lag']for z in b['points']]==[1,2,3,4,5,6]+list(range(13,38)),'EXACT31_LAG_AXIS')
  need(actual['source_id']=='OSAP:2026.10:MomRev'and actual['context_version']=='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2'and actual['own_qualification']['state']==1,'CANONICAL_IDENTITY')
  need(actual['formal_credit']==actual['qcut_calls']==actual['momentum_calls']==actual['return_zero_fill_calls']==0 and not actual['full_factor_state_certified'],'CANDIDATE_NOT_FINAL_FACTOR')
  counts[actual['state_candidate']]+=1
 need(len(seen)==n and dict(counts)==check['counts'],'EXACT_BATCH_COUNT_STATES')
 return dict(keys=n,counts=dict(counts),artifacts=[pin(folder/name)for name in ['PREPARED.json','EXPECTED_READY.json','PRODUCED.json','CHECK.json']]+[p['inputs'],w['expected'],r['output']])
def reused_first(plan):
 root=doc(FIRST/'ROOT_ACCEPTANCE.json');need(root['status']=='ROOT_BOUNDED1000_STATE_CANDIDATE_AND_ACTUAL_NATIVE_RECEIPTS_VERIFIED_NOT_FINAL_FACTOR'and root['keys']==1000 and root['formal_credit']==0,'ROOT_FIRST_REUSE_REQUIRED')
 phases={p:native(FIRST,TASK0,p)for p in ['prepare','expected','produce','check']}
 for p,v in phases.items():need(doc(v['exit']['path'])==root['native_phases'][f'native/{TASK0}/{p}.exit.json'],'ROOT_FIRST_PHASE_MATCH')
 return dict(root=pin(FIRST/'ROOT_ACCEPTANCE.json'),prepared=prepared(0,plan),batch=batch(0,0,1000),native=phases)
def verify_release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 d=doc(H/'PLAN.json');original=doc(C/'PLAN.json');need(d['buckets']==original['buckets']and d['keys']==original['keys']==489677 and len(d['buckets'])==64,'EXACT64_BUCKET_SCOPE')
 need(sum(sum(r['batch_counts'])for r in d['buckets'])==489677,'DISJOINT_SCOPE_COUNTS')
 return d
