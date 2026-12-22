"""Original supervisor.phase, exact RSS cap edit; prepare then input QA only."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='cross26.2024.bucket00.expected'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def phase_source():
 raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1,'ONE_ORIGINAL_RSS_SITE';code=code.replace(old,'cap=1<<30');original="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(original)==1,'ONE_COMMAND_BINDING_SITE';replacement="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE.parent/'cross26_ns2_input_candidate_v1/scopes/2024/bucket_00/build_expected.py')] if kind=='expected' else "+original.split('=',1)[1];return code.replace(original,replacement)
def preflight():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(r['path'])==r,'PIN_DRIFT:'+r['path']
 import recover
 a,m=recover.sources();r,b=a.context(recover.OWN);samples=json.loads((recover.OWN/'PRESPECIFIED_SAMPLES.json').read_bytes());assert samples['sample_count']==len(samples['samples'])==312 and r['scope']['year']=='2024'and r['scope']['bucket']==0
 assert not any((recover.OWN/x).exists()for x in ['EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output'])and not(H/'native').exists(),'FRESH_EXPECTED_ONLY_NO_RETRY';compile(phase_source(),str(SOURCE)+':2024_expected_oneGiB','exec');admission=recover.input_admission(required=False)
 return dict(status='NS2_2024_EXPECTED_PROMOTION_CODE_PREFLIGHT_NOT_ORACLE_PASS',input_admission=admission['status'],samples=312,rss_bytes=1<<30,threads=2,prepare_calls=0,oracle_calls=0,production_calls=0,effects=False)

def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_RUN_REQUIRED'
 import recover
 recover.input_admission(required=True)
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
