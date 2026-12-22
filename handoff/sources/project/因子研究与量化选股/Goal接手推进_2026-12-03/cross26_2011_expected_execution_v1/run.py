"""Original supervisor.phase, exact RSS cap edit; prepare then input QA only."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='cross26.2011.bucket00.expected'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def phase_source():
 raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1,'ONE_ORIGINAL_RSS_SITE';code=code.replace(old,'cap=1<<30');original="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(original)==1,'ONE_COMMAND_BINDING_SITE';replacement="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE.parent/'cross26_remaining_years_preparation_v1/2011/bucket_00/build_expected.py')] if kind=='expected' else "+original.split('=',1)[1];return code.replace(original,replacement)
def preflight():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(r['path'])==r,'PIN_DRIFT:'+r['path']
 import recover
 m=recover.module();r,b=m.context(recover.OWN);qa=m.common.doc(m.common.pin(recover.OWN/'INPUT_QA.json'));assert qa['capsule']==m.common.pin(recover.OWN/'shared_market/INPUT_READY.json');assert len(m.common.doc(b['prespecified'])['samples'])==312
 assert not any((recover.OWN/x).exists()for x in ['EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']),'FRESH_EXPECTED_ONLY_PRESERVE_EXISTING';assert not(H/'native').exists(),'NO_AUTO_RETRY';compile(phase_source(),str(SOURCE)+':expected_oneGiB','exec')
 return dict(status='EXPECTED_PROMOTION_WRAPPER_PREFLIGHT_NOT_ORACLE_PASS',phases=['expected','promotion'],samples=312,input_reused=True,prepare_calls=0,rss_bytes=1<<30,threads=2,finite_raw_check_requirement_preserved=True,effects=False)

def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_RUN_REQUIRED'
 with(H/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  s=importlib.util.spec_from_file_location('_original_cross2011_input_phase',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;exec(compile(phase_source(),str(SOURCE)+':oneGiB','exec'),vars(m))
  try:
   for kind in ['expected','promotion']:m.phase(TASK,kind)
  except BaseException as exc:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='EXPECTED_PHASE_FAILED_PRESERVE_NO_RETRY',error_type=type(exc).__name__,error=str(exc),effects=False),f,indent=2)
   raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='INDEPENDENT_EXPECTED_AND_PROMOTION_NATIVE0_WAIT_ROOT_REVIEW_NOT_FACTOR_PASS',formal_increment=0,effects=False),f,indent=2)
if __name__=='__main__':main()
