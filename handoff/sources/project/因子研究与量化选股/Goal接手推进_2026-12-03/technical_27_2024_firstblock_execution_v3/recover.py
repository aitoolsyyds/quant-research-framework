"""Explicit firstblock input gate/compute, no action on import."""
from pathlib import Path
import ast,fcntl,gc,hashlib,importlib.util,json,os,shutil,sys,uuid
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;OLD=GOAL/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';NATIVE=109467;TASK='tech265.27.2024.109467.dailycompact.firstblock'
def need(ok,why):
 if not ok:raise ValueError(why)
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);need(p.is_absolute() and not p.is_symlink(),'CANONICAL_MEMBER');b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def save(path,value):
 with Path(path).open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(path)
def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def preflight():
 plan=doc(HERE/'PLAN.json')
 for ref in doc(HERE/'CODE_RELEASE.json')['pins']+plan['source_pins']:checked(ref)
 need(plan['native']==NATIVE and plan['rss_cap']==1<<30 and plan['threads']==2 and plan['gc_enabled'] is False,'EXACT_OBSERVATION_PLAN')
 return plan
def runtime(kind):
 probe=doc(HERE/'INTERPRETER_PROBE.json');launch=doc(HERE/'native'/TASK/(kind+'.launch.json'))
 need(launch['argv']==[probe['launch_python'],'-B','-u',str(HERE/'recover.py'),kind,TASK],'EXACT_LAUNCH_ARGV')
 need(sys.executable==probe['sys_executable'] and sys.orig_argv==[probe['runtime_python'],'-B','-u',str(HERE/'recover.py'),kind,TASK],'EXACT_RUNTIME_ARGV_SEPARATELY_BOUND')
 need(os.getpid()==launch['pid'] and launch['rss_cap']==1<<30,'ACTUAL_PHASE_PID')
 return launch

def gate(plan):
 # Exact frozen prior gate, only destination HERE rebound; no full market reads.
 from types import FunctionType
 old=load(GOAL/'technical_27_2024_firstblock_execution_v1/recover.py','_prior_original_6794_gate')
 fn=old.gate
 gate=FunctionType(fn.__code__,dict(fn.__globals__,HERE=HERE),fn.__name__,fn.__defaults__,fn.__closure__)
 # The v2 real failure must be terminal, never race its old writer.
 sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 launch=doc(GOAL/'technical_27_2024_firstblock_execution_v2/native'/TASK/'compute.launch.json')
 need(process_identity(launch['pid'])!=tuple(launch['identity']),'V2_FAILED_COMPUTE_STILL_ACTIVE')
 return gate(plan)

def compute(plan):
 adoption=doc(HERE/'ROOT_COMPUTE_ADOPTION.json')
 need(adoption['status']=='ROOT_ADOPTED_ACTUAL_ANNUAL_PUBLICATION_FIXTURE_AND_EXPLICIT_FIRSTBLOCK_V3_START' and adoption['native']==NATIVE,'ROOT_ACTUAL_FIXTURE_REVIEW_REQUIRED')
 for ref in adoption['actual_publication_fixture_evidence']:checked(ref)
 receipt=doc(HERE/'INPUT_REUSE_ACCEPTANCE.json')
 for ref in receipt['destination_members']:checked(ref)
 exit=doc(HERE/'native'/TASK/'gate.exit.json');launch=doc(HERE/'native'/TASK/'gate.launch.json');need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid']==receipt['native_pid'] and exit['identity']==launch['identity'] and launch['argv'][-3:]==[str(HERE/'recover.py'),'gate',TASK],'GATE_NATIVE0_REQUIRED')
 source=GOAL/'technical_27_2024_memory_candidate_v1';sys.path.insert(0,str(source));import observe
 p=load(GOAL/'technical_ns2_production_candidate_v3/production.py','_firstblock_original_production')
 adapter=p.binding(OLD)
 from private_binding import monitor_class
 monitor=monitor_class(observe.Monitor)(HERE/'STAGES.jsonl',collect=False)
 daily=GOAL/'technical_daily_compact_assembly_candidate_v4';sys.path.insert(0,str(daily))
 for name in ['adapter','assembly','bounded_reader']:
  module=sys.modules.get(name)
  if module is not None:need(Path(module.__file__).resolve()==(daily/(name+'.py')).resolve(),'PRIVATE_DAILY_MODULE_IDENTITY')
 binding=load(daily/'firstblock_binding.py','_adopted_daily_v4_firstblock_binding')
 from private_binding import binding as private_binding
 private_first,readers=private_binding(binding,monitor)
 result=private_first(observe,adapter,HERE,monitor)(NATIVE)
 need(len(readers)==1 and readers[0].events,'ACTUAL_ORIGINAL_CONTRACT_READER_ADMISSION')
 reader_ref=save(HERE/'READBACK_ADMISSIONS.json',dict(events=readers[0].events,whole_expanded_limit=128<<20,code=pin(daily/'bounded_reader.py'),publisher_applied=False))
 need(result['complete'] is False and result['published']==1,'ONLY_ONE_NEW_ORIGINAL_BLOCK')
 folder=HERE/'runs/109467/109467';commits=sorted(folder.glob('block_*/COMMIT.json'));need(len(commits)==1 and not(folder/'READY.json').exists() and not(HERE/'runs/109467/READY.json').exists(),'ONE_COMMIT_NO_YEAR_READY')
 commit=doc(commits[0]);days=doc(OLD/'TARGETS.json')['targets'][str(NATIVE)];off=list(reversed(range(0,len(days),4)))[0];need(commits[0].parent.name==f'block_{off:03}' and commit['dates']==days[off:off+4] and commit['keys']==316*len(commit['dates']),'ORIGINAL_LATEST_FIRST_BLOCK_GEOMETRY')
 for ref in receipt['source_members']:checked(ref['source'])
 return dict(status='FIRSTBLOCK_COMPUTED_ONLY_PENDING_INDEPENDENT_NUMERIC_QA',pid=os.getpid(),result=result,commit=pin(commits[0]),keys=commit['keys'],states=commit['states'],stages=pin(HERE/'STAGES.jsonl'),readback_admissions=reader_ref,publisher_applied=False,daily_compact_source=pin(daily/'READY.json'),all_year_complete=False,all_key_arithmetic=False,formal_credit=0)

def main():
 need(len(sys.argv)==3 and sys.argv[1] in ['gate','compute'] and sys.argv[2]==TASK,'EXACT_FIRSTBLOCK_PHASE_TASK');kind=sys.argv[1];plan=preflight();runtime(kind)
 with(HERE/'phase.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  with(OLD/'owner.lock').open('r')as source_lock:
   fcntl.flock(source_lock,fcntl.LOCK_SH|fcntl.LOCK_NB)
   output=HERE/('INPUT_REUSE_ACCEPTANCE.json' if kind=='gate' else 'FIRSTBLOCK_RESULT.json');need(not output.exists(),'NO_RETRY_OR_OVERWRITE')
   result=globals()[kind](plan);save(output,result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
