"""Thin metadata wait→one original1GiB fullcheck; normal waiting does not hash large sources each poll."""
from pathlib import Path
import importlib.util,json,sys,os,time,fcntl
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_cross2012_mixed_api',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
def main():
 assert sys.argv[1:]in [['preflight'],['check'],['wait-check']];_,_,_,_,q=a.preflight()
 if sys.argv[1]=='preflight':print(json.dumps(a.build_plan()));return
 selection=a.doc(a.pin(H/'ROOT_SELECTION.json'));assert selection['status']=='ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK'and selection['code_release']==a.pin(H/'CODE_RELEASE.json')and selection['source_plan']==a.pin(H/'PLAN.json')
 with(H/'COLLECT.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  gone_since=None
  while True:
   missing=[j['id']for j in q['jobs']if not a.marker(j).exists()]
   owner=a.source_owner_state();has_terminal=(a.CONT/'TERMINAL.json').exists()
   if not missing and has_terminal and owner['original_owner_gone']:break
   if(a.CONT/'FAILED.json').exists():
    a.save(H/'SOURCE_WAIT_FAILURE.json',dict(status='SOURCE_CONTINUATION_FAILED_NO_FULLCHECK',owner=owner,missing=missing,source_failure=a.pin(a.CONT/'FAILED.json'),native_exit_not_invented=True));raise ValueError('SOURCE_CONTINUATION_FAILED_PRESERVE')
   if owner['original_owner_gone']:
    if gone_since is None:gone_since=time.monotonic()
    if time.monotonic()-gone_since>60:
     a.save(H/'SOURCE_WAIT_FAILURE.json',dict(status='SOURCE_OWNER_GONE_WITHOUT_CLOSED16_OR_TERMINAL_EXIT_UNKNOWN',owner=owner,missing=missing,has_terminal=has_terminal,receipt_grace_seconds=60,native_exit=None,fullcheck_started=False));raise ValueError('SOURCE_OWNER_GONE_UNCLOSED_EXIT_UNKNOWN')
   else:gone_since=None
   if sys.argv[1]=='check':raise ValueError('WAIT_ALL16_COMPLETE_AND_OWNER_GONE')
   time.sleep(15)
  ready=a.build_plan();assert ready['status']=='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK';a.save(H/'COLLECT_ADMISSION.json',ready)
  assert not(H/'native'/a.NATIVE_TASK/'check.launch.json').exists(),'NO_RECOMPUTE_OR_OVERWRITE'
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  source=H.parent/'fiscal_partial_recovery/supervise.py';m=a.load(source,'_cross2012_original_supervisor');m.HERE=H
  import ast
  node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(old)==1;exec(compile(text.replace(old,'cap=1<<30'),str(source)+':original_cross1GiB','exec'),vars(m));m.phase(a.NATIVE_TASK,'check')
  e=a.doc(a.pin(H/'native'/a.NATIVE_TASK/'check.exit.json'));l=a.doc(a.pin(H/'native'/a.NATIVE_TASK/'check.launch.json'));r=a.doc(a.pin(H/'RESULT.json'));assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30
  a.save(H/'TERMINAL.json',dict(status='MIXED_FULL_SCOPE_CHECK_NATIVE0_WAIT_ROOT_NO_POST',exit=a.pin(H/'native'/a.NATIVE_TASK/'check.exit.json'),launch=a.pin(H/'native'/a.NATIVE_TASK/'check.launch.json'),result=a.pin(H/'RESULT.json'),orphan_compute_exit=None,original_compute_success_claimed=False,official_post=False))
if __name__=='__main__':main()
