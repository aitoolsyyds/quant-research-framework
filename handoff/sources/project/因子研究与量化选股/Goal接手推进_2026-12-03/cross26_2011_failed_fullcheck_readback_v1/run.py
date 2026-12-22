from pathlib import Path
from types import FunctionType
import json,sys,ast,fcntl,os
import api
H=Path(__file__).resolve().parent
assert len(sys.argv)==3 and sys.argv[1]in ['preflight','check']and sys.argv[2]in api.KEYS
key=sys.argv[2];r,a,plan,collection,full,failed=api.preflight(key)
if sys.argv[1]=='preflight':print(json.dumps(dict(scope=key,keys=full['full_keys'],samples=full['independent_samples'],failed_collector_native_exit=1,production_calls=0,ready=True)));raise SystemExit(0)
dest=H/'scopes'/key
with (dest/'RUN.lock').open('a')as lease:
 fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(dest/'RESULT.json').exists()
 selection=a.doc(a.pin(dest/'ROOT_SELECTION.json'));assert selection['status']=='ROOT_SELECTED_COLD_ARTIFACT_FULL_COMPARE'and selection['code_release']==a.pin(H/'CODE_RELEASE.json')and selection['source']==a.pin(dest/'PLAN.json')
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 source=api.G/'fiscal_partial_recovery/supervise.py';text=source.read_text();site="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(site)==1;changed=text.replace(site,'cap=1<<30');assert ast.dump(ast.parse(changed.replace('cap=1<<30',site)))==ast.dump(ast.parse(text));ns=dict(__name__='_cold_artifact_original_supervisor',__file__=str(source));exec(compile(changed,str(source)+':oneGiB_only','exec'),ns);phase=FunctionType(ns['phase'].__code__,ns|dict(HERE=dest));task=a.TASK+'.failed_fullcheck_readback_v1';phase(task,'check');e=a.doc(a.pin(dest/'native'/task/'check.exit.json'));result=a.doc(a.pin(dest/'RESULT.json'));assert e['native_exit']==0 and e['pid']==result['pid'];a.save(dest/'TERMINAL.json',dict(status='COLD_ARTIFACT_CHECK0_WAIT_ROOT',result=a.pin(dest/'RESULT.json'),check_exit=a.pin(dest/'native'/task/'check.exit.json'),original_failed_native_exit=1,orphan_compute_exit=None,formal_posted=False))
