from pathlib import Path
import sys,json,fcntl
import fix
H=fix.H
assert len(sys.argv)==3 and sys.argv[1]in ['preflight','check']and sys.argv[2]in fix.B.SPECS
key=sys.argv[2];s=fix.source(key);a=s['a'];dest=H/'scopes'/key
if sys.argv[1]=='preflight':print(json.dumps(dict(key=key,old_import_exit=1,original_collector_exit=s['artifact']['native_exit'],keys=s['full']['full_keys'],samples=312,new_fullcheck_started=False)));raise SystemExit(0)
with(dest/'RUN.lock').open('a')as lease:
 fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(dest/'RESULT.json').exists()and not(dest/'native').exists()
 # Original supervisor and budgets; only new exclusive HERE.
 fix.B.phase(key,here=dest);e=a.doc(a.pin(dest/'native'/a.NATIVE_TASK/'check.exit.json'));l=a.doc(a.pin(dest/'native'/a.NATIVE_TASK/'check.launch.json'));r=a.doc(a.pin(dest/'RESULT.json'));assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30
 fix.B.save(dest/'TERMINAL.json',dict(status='IMPORT_CONTEXT_FIXED_REAL_COLD_QA0_WAIT_ROOT',result=a.pin(dest/'RESULT.json'),check_exit=a.pin(dest/'native'/a.NATIVE_TASK/'check.exit.json'),check_launch=a.pin(dest/'native'/a.NATIVE_TASK/'check.launch.json'),prior_import_failure=s['import_failure'],orphan_compute_exit=None,merge_calls=0,factor_calls=0,formal_posted=False))
