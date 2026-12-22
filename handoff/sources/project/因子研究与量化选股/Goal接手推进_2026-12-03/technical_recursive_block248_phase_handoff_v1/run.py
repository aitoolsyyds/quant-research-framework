"""Same original phase supervisor compute->real receipt/manifest->storage->WAIT_ROOT."""
from pathlib import Path
import ast,json,sys,os,hashlib,importlib.util,fcntl,time
H=Path(__file__).resolve().parent;G=H.parent;T=G/'technical_recursive_block248_three_dates_v1';TASK='recursive77.109467.block248.three_dates';PY=G.parent.parent/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity,group_rss

def need(ok,why):
 if not ok:raise ValueError(why)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def save(path,obj):
 with path.open('x')as f:json.dump(obj,f,indent=2)
 return pin(path)
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def phase_receipt(kind,result):
 phase=T/'native'/TASK;l=doc(phase/(kind+'.launch.json'));e=doc(phase/(kind+'.exit.json'))
 need(e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity'],'ACTUAL_NATIVE_OWNWAIT0_IDENTITY')
 need(l['argv']==[str(PY),'-B','-u',str(T/'recover.py'),kind,TASK]and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'EXACT_FROZEN_NATIVE_ARGV_CAP')
 need(process_identity(l['pid'])is None and group_rss().get(l['pid'],0)==0,'NATIVE_GROUP_MUST_BE_GONE_BEFORE_NEXT_PHASE')
 return dict(launch=pin(phase/(kind+'.launch.json')),exit=pin(phase/(kind+'.exit.json')))

def manifest_contract(plan,result,days):
 need(result['status']=='THREE_DATES_RECURSIVE321_CANONICAL_SINK_COMPLETE_PENDING_COLD_STORAGE_NOT_FULL_BLOCK'and result['keys']==321 and result['original_numeric_samples']==0 and result['same_runtime_and_pool']is True and result['book_constructed']is False and result['cold_QA_called']is False,'EXACT321_CANONICAL_NUMERICAL_RESULT')
 need([x['day']for x in result['days']]==plan['days']and len(days)==3,'EXACT_ORIGINAL_DESCENDING_THREE_DATES')
 for ordinal,(item,day)in enumerate(zip(result['days'],days)):
  need(day['day']==plan['days'][ordinal]==item['day']and day['keys']==107 and day['original_numeric_samples']==0,'EXACT_DAY107_NO_GOLD')


def numerical_complete(plan):
 result=doc(T/'NUMERICAL_RESULT.json');receipt=phase_receipt('compute',result);days=[doc(checked(item['receipt']))for item in result['days']];manifest_contract(plan,result,days)
 old=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';request=doc(old/'requests/109467.json');catalog=doc(checked(request['component_catalog']));allkeys=set()
 for day in days:
  expected={(day['day'],'SHARADAR:109467',r['source_id'],c)for r in catalog['sources']if r['source_id']in plan['sources']for c in r['components']};m=doc(checked(day['manifest']));need(m['status']=='COMPLETE_CANONICAL_SOURCE_SINK_NOT_PRODUCTION_COMMIT'and m['keys']==107 and len(m['entries'])==77,'COMPLETE_DAY_SOURCE_MANIFEST')
  producer=m['producer_metadata'];need(producer['complete']is True and producer['sources']==77 and {tuple(k)for k in producer['keys']}=={(k[0],k[2],k[3])for k in expected}and producer['candidate_scope_sha256']==day['numeric_scope_sha256'],'EXACT_FULL77_C131_METADATA')
  keys=set();sources=set()
  for item in m['entries']:
   r=doc(checked(item['ready']));checked(item['spool']);need(r['spool']==item['spool']and r['source_id']==item['source_id']and r['day']==day['day']==item['day']and r['producer_success']is False and r['formal_credit']==0,'SOURCE_READY_SCOPE')
   k={tuple(x)for x in r['keys']};need(len(k)==r['rows']and k<=expected and not k.intersection(keys)and r['source_id']not in sources,'EXACT_DISJOINT_SOURCE_KEYS');keys.update(k);sources.add(r['source_id'])
  need(keys==expected and sources==set(plan['sources'])and not keys.intersection(allkeys),'ALL_DAY107_EXACT');allkeys.update(keys)
 need(len(allkeys)==321,'ALL_THREE321');return dict(status='ACTUAL_COMPUTE_NATIVE0_AND_COMPLETE3_SOURCE_MANIFESTS321_VERIFIED',native=receipt,numerical_result=pin(T/'NUMERICAL_RESULT.json'),keys=321,original_numeric_samples=0)

def storage_complete():
 r=doc(T/'STORAGE_RESULT.json');receipt=phase_receipt('storage',r);need(r['status']=='THREE_DATES_RECURSIVE321_COLD_GROUP_STRUCTURE_VERIFIED_ZERO_ORIGINAL_GOLD_NOT_FULL_BLOCK'and r['keys']==321 and len(r['groups'])==231 and r['original_numeric_samples']==0 and r['full_block_aggregate_checked']is False and r['fourday_complete']is False and r['formal_credit']==0,'EXACT_COLD321_PARTIAL_RESULT')
 need(max(r['recursive_union_budget'][k]for k in ['encoded_bytes','logical_bytes','declared_bytes'])<=128<<20 and r['shared_output_bytes']<=256<<20,'ORIGINAL_AGGREGATE_LIMITS')
 for item in r['groups']:
  cm=doc(checked(item['commit']));checked(item['canonical_source'])
  for ref in cm['tables'].values():checked(ref)
  checked(cm['window'])
 return dict(result=pin(T/'STORAGE_RESULT.json'),native=receipt,keys=321,original_numeric_samples=0)

def main():
 need(sys.argv[1:]==['all'],'EXPLICIT_ROOT_COMPUTE_THEN_STORAGE');b=doc(H/'BINDING.json')
 for ref in doc(H/'RELEASE.json')['pins']+b['pins']:checked(ref)
 target=load(T/'recover.py','_frozen_three_date_entry');plan=target.preflight();target.selection('compute',plan);target.selection('storage',plan)
 need(not(T/'native'/TASK/'compute.launch.json').exists()and not(T/'native'/TASK/'storage.launch.json').exists(),'NO_DUPLICATE_OR_FAILED_PHASE_RETRY')
 with(H/'handoff.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),target_release=b['target_release'],topology='this_original_phase_supervisor_plus_one_native_group',rss_cap=1<<30,threads=2))
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
  source=G/'fiscal_partial_recovery/supervise.py';m=load(source,'_same_original_sequential_phase');m.HERE=T;node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';need(text.count(cap)==text.count(rss)==1,'EXACT_ORIGINAL_PHASE_SITES')
  observe=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_same_supervisor_scalar_rss');m.CURRENT_SUPERVISOR_RSS=observe.current_rss;text=text.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(text,str(source)+':same_supervisor_compute_to_storage_total1GiB','exec'),vars(m))
  m.phase(TASK,'compute')
  evidence=numerical_complete(plan);save(H/'COMPUTE_COMPLETION.json',evidence)
  for ref in b['pins']:checked(ref)
  m.phase(TASK,'storage')
  result=storage_complete();save(H/'TERMINAL.json',dict(status='THREE_DATE_RECURSIVE321_NATIVE_AND_COLD_STORAGE0_WAIT_ROOT_NOT_FULL4DAY',compute=pin(H/'COMPUTE_COMPLETION.json'),storage=result,full_block_complete=False,root_adoption_written=False,posted=False,formal_credit=0))
if __name__=='__main__':
 try:main()
 except BaseException as error:
  save(H/f'FAILED_{time.time_ns()}.json',dict(error=repr(error),no_retry=True,partial_outputs_preserved=True,storage_not_started_unless_actual_compute0_and_manifest321=True,posted=False));raise
