"""Observe one exact existing orphan; hold original leases, preserve unknown exit, enforce original limits only."""
from pathlib import Path
from contextlib import ExitStack
from hashlib import sha256
import ctypes,fcntl,importlib.util,json,os,signal,sys,time
H=Path(__file__).resolve().parent

def pin(p):
 p=Path(p);raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
def checked(r):assert pin(r['path'])==r,'SOURCE_PIN_DRIFT';return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,j):
 with Path(p).open('x')as f:json.dump(j,f,indent=2);f.write('\n')
 return pin(p)
def event(row):
 with(H/'OBSERVATIONS.jsonl').open('a')as f:f.write(json.dumps(row,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
def modules(plan):
 root=Path(plan['scheduler_root']);directory=root.parents[1]/'scheduler_v2';sys.path.insert(0,str(directory))
 for name,source in [('contracts',directory/'contracts.py')]:
  if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==source,'IMPORT_POLLUTION'
 def load(p,name):
  spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
 return load(directory/'state.py','_fiscal29543_original_state'),load(directory/'processes.py','_fiscal29543_original_processes')
def preflight():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 launch=doc(checked(p['launch']));assert launch['pid']==p['pid']==29543 and launch['identity']==p['identity']and launch['rss_cap']==p['rss_cap']==3*(1<<30)
 assert p['timeout_seconds']==7200 and p['log_cap']==16<<20 and p['output_cap']==256<<20 and p['disk_reserve']==8<<30
 return p

def elapsed(proc,pid,identity):
 # Reconstruct age from the same Darwin kernel start fields used by original identity.
 row=proc.ProcBSDInfo();got=proc.darwin_identity.proc(pid,3,0,ctypes.byref(row),ctypes.sizeof(row));assert got==ctypes.sizeof(row)
 key=f'{pid}|{row.pgid}|{row.start_sec}|{row.start_usec}';assert [row.pgid,sha256(key.encode()).hexdigest()]==identity,'START_FIELDS_IDENTITY_DRIFT'
 wall_age=time.time()-(row.start_sec+row.start_usec/1e6);text=proc.ps('-p',str(pid),'-o','etime=').strip();days=0
 if '-'in text:prefix,text=text.split('-',1);days=int(prefix)
 fields=list(map(int,text.split(':')));kernel_age=days*86400+sum(value*60**i for i,value in enumerate(reversed(fields)))
 assert abs(wall_age-kernel_age)<=2,'ORIGINAL_AGE_CLOCK_UNVERIFIED'
 return min(wall_age,kernel_age)  # ps truncates to a second; never reset age at adoption.

def footprint(p):
 total=0
 for f in Path(p).rglob('*'):
  try:
   if f.is_file():total+=f.stat().st_size
  except FileNotFoundError:continue  # Original atomic pending files can disappear during read-only sampling.
 return total
def limit_reason(rss,age,log_bytes,output_bytes,free,p):
 if rss>p['rss_cap']:return 'ORIGINAL_GROUP_RSS_CAP'
 if age>p['timeout_seconds']:return 'ORIGINAL7200S_CHILD_AGE_RECONSTRUCTED'
 if log_bytes>p['log_cap']:return 'ORIGINAL_LOG_CAP'
 if output_bytes>p['output_cap']:return 'ORIGINAL_COMBINED_OUTPUT_CAP'
 if free<p['disk_reserve']:return 'ORIGINAL_DISK_RESERVE'
 return None

def released(plan,terminal):
 path=H/'ROOT_LEASE_RELEASE.json'
 if not path.exists():return False
 try:r=doc(path)
 except (OSError,ValueError):return False
 return r.get('status')=='ROOT_RELEASE_ORPHAN_OBSERVER_LEASE_AFTER_READBACK'and r.get('plan')==pin(H/'PLAN.json')and r.get('terminal')==terminal

def main():
 assert sys.argv[1:]in [['preflight'],['watch']];p=preflight()
 if sys.argv[1]=='preflight':print('ORPHAN_OBSERVER_SOURCE_PREFLIGHT_ONLY_NO_LOCK_OR_SIGNAL');return
 state,proc=modules(p);root=Path(p['scheduler_root']);expected=p['identity'];pid=p['pid'];terminal=None;signalled_at=None;kill_sent=False;last_progress=0
 with ExitStack()as lease:
  lease.enter_context(state.owner(root));run=lease.enter_context(Path(p['run_lock']).open('a'));fcntl.flock(run,fcntl.LOCK_EX|fcntl.LOCK_NB)
  observer=proc.process_identity(os.getpid());save(H/'LEASE_STARTED.json',dict(status='ORIGINAL_OWNER_AND_RUN_LEASES_HELD_NOT_ORIGINAL_PARENT',pid=os.getpid(),identity=observer,target_identity=expected,plan=pin(H/'PLAN.json'),native_exit=None,source='ADOPTED_OBSERVER_NOT_PARENT'))
  # Existing launch/exit is never overwritten. No os.waitpid or subprocess.wait claim for this child.
  try:
   first=proc.process_identity(pid)
   base_age=elapsed(proc,pid,expected)if first is not None and list(first)==expected else None;base_mono=time.monotonic()
   while True:
    actual=proc.process_identity(pid);same=actual is not None and list(actual)==expected
    if not same:
     if terminal is None:
      terminal=save(H/'ORPHAN_TERMINAL.json',dict(status='EXACT_ORPHAN_DISAPPEARANCE_OBSERVED_EXIT_UNKNOWN',target_pid=pid,target_identity=expected,actual_identity=actual,native_exit=None,exit_observed=False,source='NONPARENT_OBSERVATION_NOT_WAIT',signal_requested=signalled_at is not None,all_prior_unobserved_budget_interval_unknown=True))
     if released(p,terminal):save(H/'LEASE_RELEASED.json',dict(status='ROOT_REVIEWED_RELEASE_TARGET_ALREADY_GONE',terminal=terminal,native_exit=None));return
     time.sleep(15);continue
    assert terminal is None,'TARGET_IDENTITY_REAPPEARED_AFTER_GONE'
    try:
     age=base_age+time.monotonic()-base_mono;rss=proc.group_rss().get(expected[0]);assert rss is not None,'NO_RSS_FOR_LIVE_EXACT_GROUP';log_bytes=Path(p['log']).stat().st_size;out_bytes=p['retained_bytes']+footprint(p['output']);free=__import__('shutil').disk_usage(p['output']).free;reason=limit_reason(rss,age,log_bytes,out_bytes,free,p)
    except (OSError,AssertionError)as exc:
     event(dict(event='MEASUREMENT_UNAVAILABLE_NO_UNVERIFIED_SIGNAL',error=repr(exc),identity=expected,native_exit=None));time.sleep(.5);continue
    now=time.monotonic()
    if now-last_progress>=15 or reason:
     event(dict(at_utc=time.time(),pid=pid,identity=expected,group_rss=rss,original_age_reconstructed=age,log_bytes=log_bytes,combined_output_bytes=out_bytes,disk_free=free,limit_reason=reason,original_wait_available=False));last_progress=now
    if reason and signalled_at is None:
     assert list(proc.process_identity(pid)or())==expected,'IDENTITY_CHANGED_BEFORE_SIGNAL'
     event(dict(event='SIGNAL_ONLY_VERIFIED_ORIGINAL_LIMIT_EXCEEDED',signal='SIGTERM',reason=reason,identity=expected,native_exit=None));os.killpg(expected[0],signal.SIGTERM);signalled_at=now
    elif signalled_at is not None and now-signalled_at>10 and not kill_sent:
     if list(proc.process_identity(pid)or())==expected:event(dict(event='ORIGINAL10S_TERMINATE_GRACE_EXCEEDED',signal='SIGKILL',identity=expected,native_exit=None));os.killpg(expected[0],signal.SIGKILL);kill_sent=True
    time.sleep(.5)
  except BaseException as exc:
   event(dict(event='OBSERVER_STOPPED_NO_CHILD_WAIT_OR_SUCCESS_INFERRED',error=repr(exc),target_identity=expected,native_exit=None));raise
if __name__=='__main__':main()
