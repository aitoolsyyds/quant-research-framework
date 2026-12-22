"""Two owned serial queues over frozen generic CLI; no research task is started by preflight."""
from pathlib import Path
from collections import Counter
import json,time,sys,os,fcntl,subprocess,signal,re
from evidence import HERE,GEN,PIPE,need,pin,checked,g,existing_state,verify_metadata,verify_expected,verify_native,verify_scope,original
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity,group_rss
ACTIVE=None
class ScopeFailure(RuntimeError):pass

def write(path,value,exclusive=False):
 path.parent.mkdir(parents=True,exist_ok=True)
 with path.open('x' if exclusive else 'w') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
def verify_release():
 r=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in r['pins']:checked(ref)
 g.release();return r

def lane_plan(number):
 need(number in [0,1],'EXACT_EXISTING_TWO_LANES');verify_release();q=json.loads((HERE/f'lane_{number}/QUEUE.json').read_bytes());plan=json.loads((GEN/'PLAN.json').read_bytes());all_scopes={(s['bucket'],s['year']):s for s in plan['scopes']}
 need(q['lane']==number and q['scope_count']==len(q['scopes'])==480,'EXACT480_SCOPE_LANE')
 for item in q['scopes']:need(item==all_scopes[(item['bucket'],item['year'])],'EXACT_FROZEN_GENERIC_SCOPE')
 return q

def scope_id(item):return f"tech265.{item['bucket']:02d}.{item['year']}"
def frozen_pass(path,value):
 if path.exists():need(json.loads(path.read_bytes())==value,'PREVIOUS_PASSED_SCOPE_EVIDENCE_DRIFT');return False
 write(path,value,True);return True

def action(attempt,item,kind,native=None):
 global ACTIVE
 name=scope_id(item)+'.'+kind+('' if native is None else '.'+str(native));root=attempt/'actions'/name;root.mkdir(parents=True)
 argv=[str(GEN.parents[2]/'.venv-qlib/bin/python'),'-B','-u',str(GEN/'run.py'),kind,str(item['bucket']),item['year']]
 if native is not None:argv.append(str(native))
 with (root/'stdout.log').open('x') as log:
  child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);identity=process_identity(child.pid);ACTIVE=(child,identity);start=time.monotonic();peak=0;reason=None
  write(root/'launch.json',dict(pid=child.pid,identity=identity,argv=argv,original_phase_rss_cap=1<<30,original_phase_timeout_seconds=7200,threads=2),True)
  while child.poll() is None:
   peak=max(peak,group_rss().get(child.pid,0))
   # Native/expected descendants retain their existing original phase7200s/1GiB guard.
   # The metadata-only bind has no nested phase and is bounded here as well.
   if kind=='bind' and (peak>1<<30 or time.monotonic()-start>7200):reason='METADATA_BIND_RESOURCE_OR_TIME_CAP';os.killpg(child.pid,signal.SIGTERM);break
   time.sleep(.5)
  try:code=child.wait(timeout=10)
  except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);code=child.wait()
  ACTIVE=None
 result=dict(pid=child.pid,identity=identity,argv=argv,native_exit=code,reason=reason,source='OWN_SUBPROCESS_WAIT',seconds=time.monotonic()-start,peak_sampled_cli_group_rss=peak,original_inner_phase_limits_preserved=True,effects=False);write(root/'exit.json',result,True)
 if code!=0 or reason is not None:
  with (root/'stdout.log').open('rb') as f:f.seek(max(0,(root/'stdout.log').stat().st_size-8192));tail=f.read().decode(errors='replace')
  raise ScopeFailure(json.dumps(dict(message='ORIGINAL_GENERIC_CLI_NOT_PASSED',result=result,log=str(root/'stdout.log'),tail=tail),ensure_ascii=False))
 return result

def has_native_attempt(own,native):
 return (own/'runs'/str(native)).exists() or any(p.name.split('_')[0]==str(native) for p in (own/'native').glob(str(native)+'*')) or any((own/'segments').glob(f'{native}_segment*.json'))

def execute_scope(attempt,item,receipt_dir):
 state=existing_state(item);own=Path(item['write_path'])
 if state=='UNBOUND':action(attempt,item,'bind');state=existing_state(item)
 if state=='INCOMPLETE_OR_FAILED_EXPECTATION_PRESERVE':raise ScopeFailure('PRIOR_INCOMPLETE_OR_FAILED_EXPECTATION_NO_AUTOMATIC_RETRY')
 if state=='BOUND_METADATA_ONLY':action(attempt,item,'expected')
 context=verify_expected(item);target=context[2];reused=[];computed=[]
 for sid in sorted(target['targets'],key=int):
  native=int(sid);verify_release()
  if (own/f'CHECK_{native}.json').is_file():verify_native(item,native,context);reused.append(native);continue
  if has_native_attempt(own,native):raise ScopeFailure(f'PRIOR_NATIVE_ARTIFACTS_WITHOUT_VERIFIED_CHECK_PRESERVED:{native}')
  action(attempt,item,'native',native);verify_native(item,native,context);computed.append(native)
  write(receipt_dir/'NATIVE_PROGRESS.json',dict(scope_id=scope_id(item),checked_natives=reused+computed,reused=reused,computed_this_attempt=computed,full_scope_complete=False,formal_credit=0))
 result=verify_scope(item);frozen_pass(receipt_dir/'PASSED.json',result)
 return dict(scope_id=scope_id(item),keys=item['keys'],samples=result['samples'],natives=result['natives'],evidence=pin(receipt_dir/'PASSED.json'),reused_natives=reused,computed_this_attempt=computed,formal_credit=0)

def failure_kind(error):
 text=repr(error)
 if any(s in text for s in ['PIN_DRIFT','RELEASE_DRIFT','SOURCE_DRIFT','EXACT_PARAMETER_SITE','PREPARATION_RELEASE_DRIFT','IMMUTABLE_ARTIFACT_DRIFT','PREVIOUS_PASSED_SCOPE_EVIDENCE_DRIFT']):return 'SYSTEMIC_CODE_OR_PIN_DRIFT_STOP_LANE'
 if any(s in text for s in ['RESOURCE_OR_TIME','RSS_CAP','OUTPUT_CAP','BYTE_CAP','ANNUAL_OUTPUT_RSS_OR_DISK']):return 'SCOPE_RESOURCE_FAILURE_PRESERVED'
 return 'SCOPE_FAILURE_PRESERVED'

def failure_signature(error):
 text=str(error)
 try:text=json.loads(text).get('tail',text)
 except (ValueError,TypeError,AttributeError):pass
 lines=[line.strip() for line in text.splitlines() if line.strip()]
 last=lines[-1] if lines else type(error).__name__
 return re.sub(r'\b\d+\b','#',last)

def preflight(number):
 queue=lane_plan(number);allq=[json.loads((HERE/f'lane_{n}/QUEUE.json').read_bytes()) for n in [0,1]];sets=[{scope_id(s) for s in q['scopes']} for q in allq]
 need(not sets[0]&sets[1] and len(sets[0]|sets[1])==960,'EXACT_DISJOINT960_OWNERSHIP')
 first=next(s for q in allq for s in q['scopes'] if (s['bucket'],s['year'])==(0,'2010'));probe=next(s for q in allq for s in q['scopes'] if (s['bucket'],s['year'])==(63,'2025'))
 context=verify_expected(first);record=verify_native(first,194752,context);root=json.loads((Path(first['write_path'])/'ROOT_FIRST_NATIVE_ACCEPTANCE.json').read_bytes());need(root['native']==194752 and root['check_receipt']==record['receipt'] and root['keys']==record['keys']==5372 and root['samples']==record['samples']==8,'EXACT_ROOT_FIRST_NATIVE_REUSE')
 probe_state=existing_state(probe);need(probe_state=='BOUND_METADATA_ONLY','63_2025_PROBE_NOT_ORACLE')
 return dict(status='DISJOINT960_QUEUE_PREFLIGHT_FIRST_NATIVE_REUSE_VERIFIED_NOT_STARTED',lane=number,scope_count=len(queue['scopes']),keys=queue['keys'],first_expected_samples=context[3]['sample_cases'],first_native_keys=5372,first_native_samples=8,first_native_will_be_reused=True,probe63_2025_state=probe_state,original_phase_rss_bytes=1<<30,threads=2,original_phase_timeout_seconds=7200,suggested_initial_lanes=1,formula_runs=0,official_write=False)

def main(number):
 queue=lane_plan(number);lane=HERE/f'lane_{number}';failures=[];passed=[];repeated=Counter()
 with (lane/'lane.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);identity=process_identity(os.getpid());need(identity is not None,'REAL_LANE_IDENTITY')
  attempt=lane/'attempts'/f'{time.time_ns()}_{os.getpid()}';attempt.mkdir(parents=True)
  write(attempt/'STARTED.json',dict(pid=os.getpid(),identity=identity,lane=number,queue=pin(lane/'QUEUE.json'),started_scopes=0,efficacy_authorized=False),True)
  def stopped(signum,_frame):
   active=None
   if ACTIVE and ACTIVE[0].poll() is None:
    child,child_identity=ACTIVE;actual=process_identity(child.pid)
    if child_identity is not None and actual==child_identity:
     os.killpg(child.pid,signal.SIGINT)
     try:child.wait(timeout=30)
     except subprocess.TimeoutExpired:pass
    active=dict(pid=child.pid,identity=child_identity,observed_exit=child.poll(),unsettled=child.poll() is None)
   write(attempt/'TERMINAL.json',dict(status='LANE_STOPPED_BY_SIGNAL_NO_RESTART',signal=signum,active_cli=active,passed=passed,failures=failures,full_plan_complete=False,formal_credit=0));raise SystemExit(128+signum)
  for signum in [signal.SIGINT,signal.SIGTERM,signal.SIGHUP]:signal.signal(signum,stopped)
  for item in queue['scopes']:
   sid=scope_id(item);folder=lane/'scopes'/sid;folder.mkdir(parents=True,exist_ok=True)
   try:
    verify_release()
    if (folder/'FAILED.json').exists():failures.append(dict(scope_id=sid,status='PRIOR_FAILED_SCOPE_NOT_RETRIED',evidence=pin(folder/'FAILED.json')));continue
    with (folder/'scope.lock').open('a') as lease:
     fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
     if (folder/'PASSED.json').exists():
      current=verify_scope(item);frozen_pass(folder/'PASSED.json',current);record=dict(scope_id=sid,keys=item['keys'],samples=current['samples'],natives=current['natives'],evidence=pin(folder/'PASSED.json'),reused_whole_scope=True,formal_credit=0)
     else:record=execute_scope(attempt,item,folder)
    passed.append(record)
   except Exception as error:
    kind=failure_kind(error);failure=dict(scope_id=sid,status=kind,error=repr(error),attempt=str(attempt),efficacy_authorized=False,formal_credit=0)
    if not (folder/'FAILED.json').exists():write(folder/'FAILED.json',failure,True)
    failures.append(failure)
    # Shared source/pin drift affects all remaining scopes; no loop of identical invalid work.
    if kind=='SYSTEMIC_CODE_OR_PIN_DRIFT_STOP_LANE':
     write(attempt/'TERMINAL.json',dict(status=kind,passed=passed,failures=failures,full_plan_complete=False,formal_credit=0));return
    if kind=='SCOPE_FAILURE_PRESERVED':
     signature=failure_signature(error);repeated[signature]+=1
     if repeated[signature]>=2:
      write(attempt/'TERMINAL.json',dict(status='REPEATED_IDENTICAL_FAILURE_STOPPED_FOR_REVIEW',cause_proven=False,passed=passed,failures=failures,full_plan_complete=False,formal_credit=0));return
   write(attempt/'PROGRESS.json',dict(lane=number,passed=passed,failures=failures,remaining=480-len(passed)-len(failures),formal_credit=0))
  status='ALL480_LANE_SCOPES_CHECKED_NOT_POSTED' if len(passed)==480 and not failures else 'PARTIAL_FAILED_SCOPES_PRESERVED_NOT_COMPLETE'
  write(attempt/'TERMINAL.json',dict(status=status,passed=passed,failures=failures,full_plan_complete=False,formal_credit=0,efficacy_authorized=False,effects=False))
if __name__=='__main__':
 need(len(sys.argv)==3 and sys.argv[1] in ['preflight','run'],'EXPLICIT_LANE_ACTION')
 n=int(sys.argv[2])
 if sys.argv[1]=='preflight':result=preflight(n);write(HERE/f'lane_{n}/PREFLIGHT.json',result);print(json.dumps(result,ensure_ascii=False))
 else:main(n)
