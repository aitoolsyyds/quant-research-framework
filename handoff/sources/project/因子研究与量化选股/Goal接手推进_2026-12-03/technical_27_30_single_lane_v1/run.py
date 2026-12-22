"""Parameter-only adapters around original generic.execute_scope and native phase."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,json,os,time,fcntl,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;V3=GOAL/'technical_ns2_production_candidate_v3';OLD=GOAL/'technical_bucket27_30_oldyear_execution_v1';SHARED=GOAL/'technical_generic_execution_queue_v1';PHASE=GOAL/'technical_ns2_remaining_queue_v1'
def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
q=load(PHASE/'run.py','_single_lane_original_phase');need=q.need;pin=q.pin;checked=q.checked;doc=q.doc;save=q.save
sys.path.insert(0,str(SHARED));ev=load(SHARED/'evidence.py','_single_lane_original_evidence');generic=load(SHARED/'run.py','_single_lane_original_generic')

def release():
 for ref in doc(HERE/'RELEASE.json')['pins']:checked(ref)
def split_context(item):
 sys.path.insert(0,str(V3));p=load(V3/'production.py','_single_lane_split_production');own=Path(item['write_path']);source=p.EXPECTED/'scopes'/f"bucket_{item['bucket']}"/item['year']/'ns1';scope,target,pre,expected=p.expected_binding(source)
 for name in['SCOPE_READY.json','TARGETS.json','PRESPECIFIED_READY.json','EXPECTED_READY.json']:need((own/name).read_bytes()==(source/name).read_bytes(),'EXACT_SPLIT_METADATA_SOURCE_BYTES')
 need(len(target['targets'])==item['natives']and target['component_keys']==item['keys']and pre['sample_cases']==item['sample_cases'],'EXACT_SPLIT_TARGET_DENOMINATOR')
 for ref in doc(own/'PRODUCTION_RELEASE.json')['pins']:checked(ref)
 first=next(iter(target['targets']));req=doc(own/'requests'/f'{first}.json');proof=ev.original.phase(source,'scope','expected')
 return own,scope,target,pre,expected,expected['expected_rows']+expected['stc_expected_rows'],req['input_manifest_sha256'],proof

def old_evidence():
 g=load(OLD/'generic.py','_single_lane_old_generic');ns=dict(vars(ev),g=g)
 for name in['verify_metadata','verify_expected','verify_native','verify_scope','existing_state']:
  f=getattr(ev,name);ns[name]=FunctionType(f.__code__,ns,f.__name__,f.__defaults__,f.__closure__)
 return ns

def collector_readonly_or_create(item):
 sys.path.insert(0,str(V3));m=load(V3/'collect.py','_single_lane_split_collector');own=Path(item['write_path'])
 if(own/'COLLECTED.json').exists():
  def no_write(path,value):need(Path(path)==own/'COLLECTED.json'and doc(path)==value,'COLLECTED_PROOF_DRIFT');return pin(path)
  proxy=SimpleNamespace(**vars(m.p));proxy.save=no_write;f=FunctionType(m.collect.__code__,dict(m.collect.__globals__,p=proxy),m.collect.__name__,m.collect.__defaults__,m.collect.__closure__);result=f(item['bucket'],item['year'],'ns1')
 else:result=m.collect(item['bucket'],item['year'],'ns1')
 return result|dict(natives=len(result['records']),evidence=pin(own/'COLLECTED.json'),full_bucketyear_complete=False,formal_increment=0)

def adapters(item):
 old=old_evidence()
 if item['kind']=='old_ns1':return old
 def verify_native(item,native,context=None):
  own,scope,target,pre,expected,wanted,sha,proof=context or split_context(item);sys.path.insert(0,str(V3));m=load(V3/'collect.py','_single_lane_native_reader');verify,_=m.native_verifier('ns1');record,_=verify(own,target,scope,expected,wanted,sha,native,own);return record
 return dict(existing_state=lambda x:'EXPECTED_VERIFIED'if split_context(x)else None,verify_expected=split_context,verify_native=verify_native,verify_scope=collector_readonly_or_create)

def command(item,kind,native=None):
 if item['kind']=='split_ns1':
  need(kind=='native'and native is not None,'SPLIT_EXPECTED_NEVER_RECOMPUTED');return[str(q.PYTHON),'-B','-u',str(V3/'run.py'),'native',str(item['bucket']),item['year'],'ns1',str(native)]
 need(kind in['expected','native']and(kind!='native'or native is not None),'OLD_BOUND_METADATA_NO_REBIND')
 return[str(q.PYTHON),'-B','-u',str(OLD/'run.py'),kind,str(item['bucket']),item['year']]+([]if native is None else[str(native)])

def action(attempt,item,kind,native=None):
 release();name=f"{item['bucket']}_{item['year']}_{kind}"+(''if native is None else f'_{native}');folder=attempt/'actions'/name;need(not folder.exists(),'NO_ACTION_RETRY');folder.mkdir(parents=True)
 phase=FunctionType(q.phase.__code__,dict(q.phase.__globals__,argv=lambda job,phase_kind:command(item,kind,native)),q.phase.__name__,q.phase.__defaults__,q.phase.__closure__)
 if native is None:maximum=7200
 else:
  if item['kind']=='split_ns1':job=next(x for x in doc(Path(item['write_path'])/'QUEUE.json')['jobs']if x['native']==native);maximum=(job['maximum_native_segments']+1)*7210+120
  else:days=doc(Path(item['write_path'])/'TARGETS.json')['targets'][str(native)];maximum=((((len(days)+3)//4+11)//12)+1)*7210+120
 return phase((item['bucket'],item['year'],native),kind,folder,maximum)

def scope_id(item):return f"tech265.{item['bucket']:02d}.{item['year']}.{item['kind']}"
def execute(item,attempt,folder):
 a=adapters(item);ns=dict(generic.execute_scope.__globals__,**a,action=action,verify_release=release,scope_id=scope_id)
 f=FunctionType(generic.execute_scope.__code__,ns,generic.execute_scope.__name__,generic.execute_scope.__defaults__,generic.execute_scope.__closure__)
 return f(attempt,item,folder)

def main():
 need(sys.argv[1:]==['run'],'EXPLICIT_SINGLE_LANE_RUN');release();records=[]
 with(HERE/'lane.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);plan=doc(HERE/'PLAN.json');attempt=HERE/'attempts'/f'{time.time_ns()}_{os.getpid()}';attempt.mkdir(parents=True);save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=q.process_identity(os.getpid()),plan=pin(HERE/'PLAN.json'),single_lane=True,formal_credit=0))
  for item in plan['scopes']:
   release();folder=HERE/'scopes'/scope_id(item);folder.mkdir(parents=True,exist_ok=True)
   if(folder/'FAILED.json').exists():raise RuntimeError('PRIOR_SCOPE_FAILURE_PRESERVED_NO_RETRY')
   try:
    if(folder/'PASSED.json').exists():
     current=adapters(item)['verify_scope'](item);need(doc(folder/'PASSED.json')==current,'COMPLETE_SCOPE_PROOF_DRIFT');record=dict(scope_id=scope_id(item),keys=item['keys'],samples=current['samples'],natives=current['natives'],evidence=pin(folder/'PASSED.json'),reused_whole_scope=True,formal_credit=0)
    else:record=execute(item,attempt,folder)
    records.append(record);save(attempt/f"PROGRESS_{len(records):02d}.json",dict(passed=records,remaining=len(plan['scopes'])-len(records),formal_credit=0))
   except BaseException as error:
    if not(folder/'FAILED.json').exists():save(folder/'FAILED.json',dict(status='STOPPED_NO_RETRY',reason=repr(error),attempt=str(attempt),formal_credit=0))
    raise
  save(attempt/'TERMINAL.json',dict(status='ALL32_SCOPED_PROOFS_VERIFIED_NOT_POSTED',records=records,keys=sum(x['keys']for x in records),formal_write=False,full_history_complete=False))
if __name__=='__main__':main()
