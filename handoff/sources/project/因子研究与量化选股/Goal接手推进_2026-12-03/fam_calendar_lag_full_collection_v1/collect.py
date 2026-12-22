"""Deterministic independent collection/state and prespecified source-row QA.
No gate/oracle/math imports. Does not write execution or formal ledgers.
"""
from pathlib import Path
from collections import Counter,defaultdict
from datetime import datetime
import argparse,gzip,json,hashlib,importlib.util,time
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;EXEC=BASE/'fam_calendar_lag_full_execution_v1'
class Audit:
 def __init__(self):self.cache={};self.hash_reads=[];self.source_reads=[]
 def pin(self,path):
  path=Path(path).resolve();st=path.stat();key=str(path)
  if key in self.cache:
   stamp,ref=self.cache[key];assert stamp==(st.st_size,st.st_mtime_ns),'IMMUTABLE_FILE_CHANGED';return ref
  h=hashlib.sha256()
  with path.open('rb')as f:
   for b in iter(lambda:f.read(1048576),b''):h.update(b)
  ref=dict(path=key,bytes=st.st_size,sha256=h.hexdigest());self.cache[key]=((st.st_size,st.st_mtime_ns),ref);self.hash_reads.append(ref);return ref
 def checked(self,ref):assert self.pin(ref['path'])==ref,ref['path'];return Path(ref['path'])
 def closure(self,obj):
  if isinstance(obj,dict):
   if set(['path','bytes','sha256'])<=set(obj):self.checked({k:obj[k]for k in ['path','bytes','sha256']})
   else:
    for v in obj.values():self.closure(v)
  elif isinstance(obj,list):
   for v in obj:self.closure(v)
 def doc(self,p):return json.loads(Path(p).read_text())
 def rows(self,ref):
  with gzip.open(self.checked(ref),'rt')as f:
   for line in f:yield json.loads(line)

def monthlag(T,j):
 y,m=map(int,T.split('-'));y,m=divmod(y*12+m-1-j,12);return f'{y:04d}-{m+1:02d}'
def stamp(v):
 if type(v)is not str:return None
 try:d=datetime.fromisoformat(v)
 except ValueError:return None
 return d if d.tzinfo is not None and d.utcoffset()is not None else None

def check_row(r,w,bundle):
 own=bundle['own'];key=r['native'],r['month'];assert key==(w['native'],w['month'])==(own['native'],own['month'])
 assert r['state_candidate']==w['state_candidate']and r['value']is None and r['source_id']=='OSAP:2026.10:FirmAgeMom'
 assert r['final_factor_certified']is False and r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0
 assert r['actual_available_at']is r['actual_published_at']is None and r['return_policy_adopted']is False
 assert own['pre_filter_decision']=='PASS'and own['factor_state_candidate']=='PENDING_REFERENCE'
 assert r['signal_available_at']==own['signal_available_at'];cut=stamp(r['signal_available_at']);assert cut is not None
 evidence=r['all_five_lag_diagnostics'];assert len(evidence)==len(bundle['rows'])==5
 assert [e['lag']for e in evidence]==[1,2,3,4,5]and[e['status']for e in evidence]==w['lag_statuses']
 for j,e in enumerate(evidence,1):
  assert e['native']==key[0]and e['target_month']==key[1]and e['lag_month']==monthlag(key[1],j)
  assert e['target_signal_at']==r['signal_available_at']and not e['return_value_evaluated']and not e['final_factor_certified']
  assert e['qcut_calls']==e['momentum_calls']==e['return_zero_fill_calls']==e['formal_credit']==0
  assert e['actual_available_at']is e['actual_published_at']is None
  if e['latest_required_at']is not None:assert stamp(e['latest_required_at'])is not None and stamp(e['latest_required_at'])<=cut
  for dep in e['dependencies']:assert stamp(dep['known_at'])is not None and stamp(dep['known_at'])<=cut
  assert len(bundle['rows'][j-1])in[0,1]
  if bundle['rows'][j-1]:assert(bundle['rows'][j-1][0]['permaticker'],bundle['rows'][j-1][0]['month'])==(key[0],monthlag(key[1],j))
 assert r['state_candidate']in['SOURCE_NULL','PENDING_REFERENCE_AND_RETURN_POLICY','HELD_LAG_EVIDENCE']
 if r['state_candidate']=='SOURCE_NULL':
  assert r['null_witness']['terminal_null_witness']is True
  assert r['null_witness']['status']in['ABSENT_CONFIRMED','FILTERED_AGE_LT12','FILTERED_NOMINAL_LT5']
  assert stamp(r['latest_required_at'])is not None and stamp(r['latest_required_at'])<=cut
 return key

def compare_source_row(stored,row):
 if row is None:assert stored==[];return
 assert row['source_observed_month_row']is True
 expected=json.loads(json.dumps(row,default=str,allow_nan=False))
 assert stored==[expected],'ALL_FIELD_SOURCE_MISMATCH'

def owner_process_api():
 path=BASE.parent/'本地自动流水线_2026-12-03/scheduler_v2/processes.py';spec=importlib.util.spec_from_file_location('_existing_readonly_identity',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def admit_owner(a,wait):
 owner=a.doc(HERE/'OWNER.json');launch=a.doc(a.checked(owner['launch']));assert launch['pid']==91710 and launch['identity']==owner['identity']
 proc=owner_process_api()
 while True:
  actual=proc.process_identity(91710)
  if actual is None:break
  assert tuple(actual)==tuple(owner['identity']),'OWNER_PID_REUSED_NO_FOLLOW'
  if not wait:raise RuntimeError('OWNER_STILL_RUNNING_COLLECTION_NOT_ADMITTED')
  time.sleep(10)
 assert (EXEC/'TERMINAL.json').is_file(),'OWNER_EXIT_WITHOUT_TERMINAL'
 return owner

def main():
 parser=argparse.ArgumentParser();parser.add_argument('--wait-owner',action='store_true');args=parser.parse_args();a=Audit()
 release=a.doc(HERE/'RELEASE.json');a.closure(release);a.closure(a.doc(EXEC/'RELEASE.json'));a.closure(a.doc(EXEC/'ROOT_EXECUTION_RELEASE.json'));owner=admit_owner(a,args.wait_owner);a.closure(release);a.closure(a.doc(EXEC/'RELEASE.json'))
 plan=a.doc(EXEC/'PLAN.json');a.closure(plan);terminal=a.doc(EXEC/'TERMINAL.json')
 assert terminal['status']=='ALL_REMAINING328261_NATIVE_PHASES_DONE_PENDING_ROOT_ACCEPTANCE'and terminal['reused_smoke_keys']==100 and terminal['formal_credit']==0 and not terminal['final_factor_certified']
 completed={r['task']:r for r in terminal['completed']};assert len(completed)==len(plan['batches'])==363
 samples=a.doc(EXEC/'SOURCE_SAMPLE_PLAN.json');wanted={r['task']:{tuple(k)for k in r['keys']}for r in samples['records']}
 seen=set();counts=Counter();lagcounts=Counter();samplebundles=defaultdict(list);records=[];io=[]
 for batch in plan['batches']:
  task=batch['task'];folder=EXEC/'runs'/task;done=completed[task];keys=[tuple(k)for k in a.doc(a.checked(batch['keys']))['keys']]
  assert done['bucket']==batch['bucket']and done['keys']==len(keys)==batch['count']
  for phase,artifact in [('prepare','PREPARED.json'),('compute','COMPUTED.json'),('check','CHECK.json')]:
   out=EXEC/'native'/task;exit=a.doc(out/(phase+'.exit.json'));launch=a.doc(out/(phase+'.launch.json'))
   assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None
   assert exit['pid']==launch['pid']and exit['identity']==launch['identity']and launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=1<<30
   assert launch['argv'][-2:]==[phase,task]and Path(launch['argv'][-3])==EXEC/'recover.py'
   assert done['phases'][phase]['native_exit']==a.pin(out/(phase+'.exit.json'))and done['phases'][phase]['artifact']==a.pin(folder/artifact)
  prep=a.doc(folder/'PREPARED.json');made=a.doc(folder/'COMPUTED.json');check=a.doc(folder/'CHECK.json')
  for document in [prep,made,check]:a.closure(document)
  assert made['prepared']==a.pin(folder/'PREPARED.json')and made['expected']==prep['expected']==check['expected']and made['output']==check['output']
  assert prep['selected']==prep['limit']==made['keys']==check['keys']==len(keys)and prep['bucket']==batch['bucket']
  exp=a.doc(a.checked(prep['expected']));assert exp['gate_imported']is False and exp['gate_outputs_opened']is False
  expectations=exp['cases'];assert len(expectations)==len(keys)
  n=0;batchcounts=Counter();ready=a.doc(a.checked(prep['input_ready']))
  for r,w,bundle,key in zip(a.rows(made['output']),expectations,a.rows(prep['inputs']),keys,strict=True):
   assert bundle['prefix']['current_fact_pin']==prep['fact'] and bundle['prefix']['input_pins']=={k:ready[k]for k in ['prefix','monthly_extension']}
   assert bundle['prefix']['native']==key[0] and bundle['prefix']['target_month']==key[1]
   assert bundle['prefix']['complete']is bundle['prefix']['lookup_complete']is bundle['prefix']['unique_native_months']is True
   assert bundle['prefix']['coverage_end_month']==bundle['prefix']['prefix_asof_month']==key[1]
   assert bundle['prefix']['row_retention']=='ALL_OBSERVED_NATIVE_MONTHS_NOT_OUTPUT_FILTERED'
   assert check_row(r,w,bundle)==key and key not in seen and key[0]%64==batch['bucket'];seen.add(key);n+=1;counts[r['state_candidate']]+=1;batchcounts[r['state_candidate']]+=1
   lagcounts.update(e['status']for e in r['all_five_lag_diagnostics'])
   if key in wanted[task]:samplebundles[batch['bucket']].append(dict(task=task,key=key,bundle=bundle))
  assert n==len(keys) and dict(batchcounts)==check['counts']
  ioref=a.pin(folder/'IO_ACCOUNTING.json');io.append(dict(task=task,receipt=ioref))
  records.append(dict(task=task,keys=n,prepared=a.pin(folder/'PREPARED.json'),computed=a.pin(folder/'COMPUTED.json'),check=a.pin(folder/'CHECK.json')))
 assert len(seen)==328261 and sum(lagcounts.values())==1641305
 # Reused100 retains actual original candidate and v2 independent expected/rootproof.
 exclusion=plan['exclusion_evidence'];a.closure(exclusion);oldroot=a.doc(a.checked(exclusion['root']));oldexp=a.doc(a.checked(exclusion['expected']))['cases'];reusekeys=set();reusecounts=Counter()
 for r,w in zip(a.rows(exclusion['candidate']),oldexp,strict=True):
  key=r['native'],r['month'];assert key==(w['native'],w['month'])and key not in reusekeys and key not in seen
  assert r['state_candidate']==w['state_candidate']and[e['status']for e in r['all_five_lag_diagnostics']]==w['lag_statuses']
  assert r['value']is None and not r['final_factor_certified']and r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0 and not r['return_policy_adopted']
  for e in r['all_five_lag_diagnostics']:assert e['qcut_calls']==e['momentum_calls']==e['return_zero_fill_calls']==0 and not e['return_value_evaluated']
  reusekeys.add(key);reusecounts[r['state_candidate']]+=1;batchcounts[r['state_candidate']]+=1
 assert reusekeys=={tuple(k)for k in plan['excluded_keys']}and len(reusekeys)==oldroot['targets']==100
 # Independently compare entire ownPASS universe, not merely arithmetic totals.
 ownkeys=set()
 for ref in plan['own_candidates']:
  for r in a.rows(ref):
   if r['pre_filter_decision']=='PASS':
    key=r['native'],r['month'];assert key not in ownkeys;ownkeys.add(key)
 assert seen|reusekeys==ownkeys and len(ownkeys)==328361
 source_qa(a,samplebundles,samples)
 result=dict(terminal=a.pin(EXEC/'TERMINAL.json'),status='FULL_REMAINING_AND_REUSED_TARGET_STATE_COVERAGE_SOURCE_QA_CANDIDATE_NOT_FINAL_FAM',owner=owner,targets=328361,new_targets=328261,reused_targets=100,new_counts=dict(counts),reused_counts=dict(reusecounts),combined_counts=dict(counts+reusecounts),new_lag_state_counts=dict(lagcounts),batches=records,source_samples=dict(targets=samples['targets'],lag_coordinates=samples['lag_coordinates'],all_fields_compared=True),hash_reads=a.hash_reads,source_read_requests=a.source_reads,execution_io_receipts=io,return_policy_adopted=False,whole_reference_pool_confirmed=False,finite_factor_arithmetic_cases=0,final_factor_certified=False,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,efficacy_authorized=False)
 with (HERE/'COLLECTION.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items()if k not in['batches','hash_reads','source_read_requests','execution_io_receipts','owner']},ensure_ascii=False))

def source_qa(a,bybucket,samples):
 import pyarrow.parquet as pq
 pq_module=__import__('pyarrow');pq_module.set_cpu_count(2);pq_module.set_io_thread_count(2)
 full=a.doc(BASE/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json');readyrefs={r['bucket']:r['ready']for r in full['records']}
 count=coords=0
 for bucket in sorted(bybucket):
  ready=a.doc(a.checked(readyrefs[bucket]));lookup={}
  for kind in ['prefix','monthly_extension']:
   ref=ready[kind];path=a.checked(ref);a.source_reads.append(dict(bucket=bucket,kind=kind,pin=ref,operation='ONE_FULL_TABLE_READ_PER_BUCKET',file_bytes_are_encoded_size_not_OS_IO=True))
   for row in pq.read_table(path,use_threads=False).to_pylist():
    key=row['permaticker'],row['month'];assert key not in lookup,'DUPLICATE_SOURCE_NATIVE_MONTH'
    lookup[key]=row
  for sample in bybucket[bucket]:
   bundle=sample['bundle'];native,T=sample['key'];assert bundle['prefix']['input_pins']=={k:ready[k]for k in['prefix','monthly_extension']}
   assert bundle['prefix']['complete']is bundle['prefix']['lookup_complete']is bundle['prefix']['unique_native_months']is True
   assert bundle['prefix']['row_retention']=='ALL_OBSERVED_NATIVE_MONTHS_NOT_OUTPUT_FILTERED'
   assert bundle['prefix']['coverage_start_month']=='1997-12'and bundle['prefix']['coverage_end_month']==bundle['prefix']['prefix_asof_month']==T
   count+=1
   for j,stored in enumerate(bundle['rows'],1):
    L=monthlag(T,j);row=lookup.get((native,L));coords+=1
    compare_source_row(stored,row)
  del lookup
 assert count==samples['targets']==726 and coords==samples['lag_coordinates']==3630
if __name__=='__main__':main()
