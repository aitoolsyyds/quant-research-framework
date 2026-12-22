"""Original supervisor.phase, exact RSS cap edit; prepare then input QA only."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='cross26.2024.bucket00.input'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def phase_source():
 raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1,'ONE_ORIGINAL_RSS_SITE';return code.replace(old,'cap=1<<30')
def preflight():
 import adapter as a
 own=H/'scopes/2024/bucket_00';r,b=a.context(own);a.role_context();a.sources('2024');assert b['shape']==[3024,503,5]and r['scope']['year']=='2024'and r['scope']['bucket']==0 and b['namespace2_required']is True
 assert not any((own/x).exists()for x in ['shared_market','SOURCE_ROLE_QA.json','INPUT_QA.json','EXPECTED_CANDIDATE.json','production_output'])and not(H/'native').exists(),'FRESH_INPUT_ONLY_PRESERVE_FAILURE'
 return dict(status='NS2_2024_INPUT_WRAPPER_PREFLIGHT_NOT_REAL_INPUT_PASS',phases=['prepare','input_qa'],shape=b['shape'],sample_count=312,full_reference=21052,ns2_scope_end_rows={'641563':161,'641950':117},calendar_tail_read='2025-01-02',terminal_sentinel_used=False,prepare_calls=0,oracle_calls=0,production_calls=0,effects=False)

def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_RUN_REQUIRED'
 with(H/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  s=importlib.util.spec_from_file_location('_original_cross2011_input_phase',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;exec(compile(phase_source(),str(SOURCE)+':oneGiB','exec'),vars(m))
  try:
   for kind in ['prepare','input_qa']:m.phase(TASK,kind)
  except BaseException as exc:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='INPUT_PHASE_FAILED_PRESERVE_NO_RETRY',error_type=type(exc).__name__,error=str(exc),effects=False),f,indent=2)
   raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='REAL_PREPARE_AND_ARRAY_QA_NATIVE0_WAIT_ROOT_ADOPTION_NOT_FACTOR_PASS',formal_increment=0,effects=False),f,indent=2)
if __name__=='__main__':main()
