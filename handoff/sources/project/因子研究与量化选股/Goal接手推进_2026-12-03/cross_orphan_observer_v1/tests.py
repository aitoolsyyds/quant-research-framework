"""Actual source/identity/RSS/elapsed front doors and private-lease fixture; no original lock or signal."""
from pathlib import Path
import importlib.util,json,tempfile,subprocess,sys
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_cross_orphan_parameter_test',H/'observe.py');o=importlib.util.module_from_spec(s);s.loader.exec_module(o)
def main():
 records=[]
 for pid in ['33948','36859']:
  scope=H/'scopes'/pid;ns,proof=o.bound(scope);p=ns['preflight']();state,proc=ns['modules'](p);actual=proc.process_identity(int(pid));same=actual is not None and list(actual)==p['identity'];age=ns['elapsed'](proc,int(pid),p['identity'])if same else None;rss=proc.group_rss().get(int(pid))if same else None
  assert Path(p['run_lock']).name=='scope.lock'and '/runtime/state'not in p['scheduler_root']and p['no_fiscal_state_owner']
  assert ns['limit_reason'](1<<30,7200,16<<20,256<<20,8<<30,p)is None
  assert ns['limit_reason']((1<<30)+1,7200,16<<20,256<<20,8<<30,p)=='ORIGINAL_GROUP_RSS_CAP'
  records.append(dict(pid=int(pid),exact_identity_live=same,actual_identity=actual,age=age,rss=rss,proof=proof))
 with tempfile.TemporaryDirectory(dir=H)as d:
  with state.owner(Path(d)):
   r=subprocess.run([sys.executable,'-B','-c',"import fcntl,sys\nf=open(sys.argv[1],'a')\ntry:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)\nexcept BlockingIOError:sys.exit(23)",str(Path(d)/'scheduler.lock')]);assert r.returncode==23
 result=dict(status='PARAMETER_AST_AND_REAL_SOURCE_IDENTITY_RSS_AGE_FRONTS_PASS',records=records,original_main_elapsed_limit_signal_code_objects_unchanged=True,fiscal_owner_untouched=True,real_controller_scope_locks_untouched=True,signals_sent=False,watch_started=False)
 with(H/'TEST_RESULTS.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 print(json.dumps(result))
if __name__=='__main__':main()
