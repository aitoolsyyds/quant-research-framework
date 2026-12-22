"""Boundary and lease fixtures only; never signal or acquire real runtime/RUN locks."""
from pathlib import Path
import importlib.util,json,tempfile,subprocess,sys,fcntl
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_exact_fiscal29543_observer',H/'observe.py');o=importlib.util.module_from_spec(s);s.loader.exec_module(o)
def main():
 p=o.preflight();state,proc=o.modules(p);assert list(proc.process_identity(p['pid'])or())==p['identity'];age=o.elapsed(proc,p['pid'],p['identity']);assert age>3600
 base=dict(rss=p['rss_cap'],age=7200,log_bytes=p['log_cap'],output_bytes=p['output_cap'],free=p['disk_reserve'],p=p);assert o.limit_reason(**base)is None
 for k,delta,expect in [('rss',1,'ORIGINAL_GROUP_RSS_CAP'),('age',.01,'ORIGINAL7200S_CHILD_AGE_RECONSTRUCTED'),('log_bytes',1,'ORIGINAL_LOG_CAP'),('output_bytes',1,'ORIGINAL_COMBINED_OUTPUT_CAP'),('free',-1,'ORIGINAL_DISK_RESERVE')]:
  values=base|{k:base[k]+delta};assert o.limit_reason(**values)==expect
 with tempfile.TemporaryDirectory(dir=H)as d:
  root=Path(d)
  with state.owner(root):
   r=subprocess.run([sys.executable,'-B','-c',"import fcntl,sys\nf=open(sys.argv[1],'a')\ntry:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)\nexcept BlockingIOError:sys.exit(23)\nsys.exit(0)",str(root/'scheduler.lock')],capture_output=True,text=True);assert r.returncode==23
  # Nonparent monitor never calls waitpid/wait and guards release by exact terminal+plan pins.
  assert 'os.waitpid('not in(H/'observe.py').read_text()
 result=dict(status='BOUNDARY_ORIGINAL_LEASE_FIXTURES_AND_LIVE_IDENTITY_READBACK_PASS',limits=5,real_target_identity_match=True,reconstructed_original_age_at_test=age,scheduler_fixture_competitor_blocked=True,real_owner_lock_acquired=False,real_RUN_lock_acquired=False,signals_sent=False,native_exit_known=False)
 with(H/'TEST_RESULTS.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 print(json.dumps(dict(status=result['status'],actual_age=age,signals=False)))
if __name__=='__main__':main()
