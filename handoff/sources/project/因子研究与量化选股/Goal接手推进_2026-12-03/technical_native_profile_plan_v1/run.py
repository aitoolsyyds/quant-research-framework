"""Explicit single real-output cProfile run, never a throwaway recalculation."""
from pathlib import Path
import ast,json,sys,importlib.util,fcntl,signal,os,time
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;QUEUE=GOAL/'technical_generic_execution_queue_v1'
sys.path.insert(0,str(QUEUE));import evidence as e
sp=importlib.util.spec_from_file_location('_profile_reused_queue_actions',QUEUE/'run.py');queue=importlib.util.module_from_spec(sp);sp.loader.exec_module(queue)
SOURCE=GOAL/'fiscal_partial_recovery/supervise.py'
def write(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def plan():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:e.checked(ref)
 return json.loads((HERE/'PLAN.json').read_bytes())
def profile_argv(own,native):
 return [str(e.GEN.parents[2]/'.venv-qlib/bin/python'),'-B','-u','-m','cProfile','-o',str(HERE/'native_compute.pstats'),str(own/'recover.py'),'compute',f'{native}_segment001']
def phase(own,task,kind,*,profile=False):
 spec=importlib.util.spec_from_file_location('_profile_original_bounded_phase',SOURCE);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=own;raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";e.need(code.count(old)==1,'ORIGINAL_CAP_SITE');code=code.replace(old,'cap=1<<30')
 if profile:
  statement=next(n for n in ast.parse(code).body[0].body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='command' for t in n.targets));oldcommand=ast.get_source_segment(code,statement);e.need(code.count(oldcommand)==1,'EXACT_ORIGINAL_COMMAND_SITE');code=code.replace(oldcommand,'command=PROFILE_ARGV');s.PROFILE_ARGV=profile_argv(own,int(task.split('_')[0]));e.need(s.PROFILE_ARGV[-2:]==[kind,task],'PROFILE_SUFFIX_UNCHANGED')
 exec(compile(code,str(SOURCE)+':explicit_cProfile_argv' if profile else str(SOURCE)+':original1GiB_check','exec'),vars(s));s.phase(task,kind)
 return json.loads((own/'native'/task/(kind+'.exit.json')).read_bytes())

def preflight():
 p=plan();item=p['selected_scope'];e.need((item['bucket'],item['year'],p['native'])==(40,'2025',198376) and 0<len(p['target_dates'])<=48 and p['native_blocks']<=12,'EXACT_METADATA_SELECTED_PROFILE_NATIVE');lane=json.loads(e.checked(p['lane1_queue']).read_bytes());e.need(item in lane['scopes'] and e.existing_state(item)=='UNBOUND','LANE1_UNCOMPUTED_SCOPE_REQUIRED');e.need(not any((HERE/x).exists() for x in ['execution','native_compute.pstats','TERMINAL.json']),'PROFILE_NOT_REPEATED');own=Path(item['write_path']);argv=profile_argv(own,p['native']);e.need(argv[-3:]==[str(own/'recover.py'),'compute','198376_segment001'],'EXACT_ORIGINAL_ENTRY_SUFFIX')
 return dict(status='PROFILE_PLAN_PREFLIGHT_METADATA_ONLY_NOT_RUN',bucket=40,year='2025',native=198376,keys=12008,samples=8,targets=38,blocks=10,history_indexed_first=p['indexed_first_physical'],argv=argv,rss_bytes=1<<30,threads=2,timeout_seconds=7200,profile_instrumented=True,original_compute_recovery_entry=True,future_lane1_verified_check_reusable=True,quote_reads=0,oracle_calls=0,production_calls=0,effects=False)

def main():
 e.need(sys.argv[1:] in [['preflight'],['run']],'EXPLICIT_PROFILE_ACTION');check=preflight()
 if sys.argv[1:] == ['preflight']:print(json.dumps(check));return
 p=plan();item=p['selected_scope'];native=p['native'];own=Path(item['write_path']);attempt=HERE/'execution'
 with Path(p['scope_owner_lock']).open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);e.need(e.existing_state(item)=='UNBOUND','NO_EXISTING_CALCULATION_OVERWRITE');attempt.mkdir()
  def stopped(signum,_frame):
   if queue.ACTIVE and queue.ACTIVE[0].poll() is None:
    child,identity=queue.ACTIVE
    if identity is not None and queue.process_identity(child.pid)==identity:
     os.killpg(child.pid,signal.SIGINT)
     try:child.wait(timeout=30)
     except queue.subprocess.TimeoutExpired:pass
   raise KeyboardInterrupt('PROFILE_CONTROLLER_SIGNAL:'+str(signum))
  for signum in [signal.SIGTERM,signal.SIGHUP]:signal.signal(signum,stopped)
  try:
   for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
   queue.action(attempt,item,'bind');queue.action(attempt,item,'expected');context=e.verify_expected(item)
   e.need(context[2]['targets'][str(native)]==p['target_dates'] and sum(x['native']==native for x in context[3]['samples'])*4==p['native_samples'],'SAME_FROZEN_TARGETS_AND_SAMPLES')
   with (own/'owner.lock').open('a') as scopelease:
    fcntl.flock(scopelease,fcntl.LOCK_EX|fcntl.LOCK_NB);e.need(not (own/'runs'/str(native)).exists() and not (own/f'CHECK_{native}.json').exists(),'FRESH_NATIVE_ONLY')
    receipt=phase(own,f'{native}_segment001','compute',profile=True);profile=HERE/'native_compute.pstats';e.need(profile.is_file() and profile.stat().st_size<=64<<20,'EXPLICIT_DIAGNOSTIC_FILE64MIB_CAP');segment=json.loads((own/'segments'/f'{native}_segment001.json').read_bytes());e.need(segment['pid']==receipt['pid'] and segment['result']['complete'] is True and segment['result']['keys']==p['native_keys'] and segment['result']['ready']==e.pin(own/'runs'/str(native)/'READY.json'),'PROFILE_REAL_PID_SEGMENT_READY_BINDING')
    phase(own,str(native),'check');record=e.verify_native(item,native,context)
   write(HERE/'PROFILE_PROVENANCE.json',dict(status='REAL_ORIGINAL_OUTPUT_PROFILE_COMPUTE_AND_CHECK_NATIVE0_NOT_POSTED',selected_scope=item,native=native,record=record,profile=e.pin(profile),profile_launch=e.pin(own/'native'/f'{native}_segment001/compute.launch.json'),profile_exit=e.pin(own/'native'/f'{native}_segment001/compute.exit.json'),instrumentation='Python standard library -m cProfile -o over exact original recover.py compute task;CPU timings include profiling overhead',source_phase=e.pin(SOURCE),controller=e.pin(HERE/'run.py'),same_scope_expected_source_math_tolerance=True,unprofiled_baseline=False,throwaway=False,reusable_by_original_lane1=True,formal_increment=0,effects=False))
   write(HERE/'TERMINAL.json',dict(status='PROFILED_REAL_NATIVE_AND_ORIGINAL_CHECK_PASSED_NOT_POSTED',native=native,keys=p['native_keys'],samples=p['native_samples'],full_scope_complete=False,formal_increment=0,effects=False))
  except BaseException as error:
   if not (HERE/'TERMINAL.json').exists():write(HERE/'TERMINAL.json',dict(status='PROFILE_PLAN_FAILED_OR_INTERRUPTED_PRESERVE_NO_RETRY',error=repr(error),full_scope_complete=False,formal_increment=0,effects=False))
   raise
if __name__=='__main__':main()
