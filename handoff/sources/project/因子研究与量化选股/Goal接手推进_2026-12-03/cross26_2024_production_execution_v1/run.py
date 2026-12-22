"""Original supervisor.phase, exact RSS cap edit; prepare then input QA only."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='cross26.2024.bucket00.production'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def phase_source():
 raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1,'ONE_ORIGINAL_RSS_SITE';return code.replace(old,'cap=1<<30')
def preflight():
 for ref in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(ref['path'])==ref,'PIN_DRIFT:'+ref['path']
 import recover
 recover.input_admission();recover.expected_admission();a,m=recover.sources();r,b=a.context(recover.OWN);gold=json.loads((recover.OWN/'GOLD_READY.json').read_bytes());assert gold['sample_count']==312 and r['scope']['year']=='2024'and r['scope']['bucket']==0 and r['scope']['candidates']==21052;assert r['endpoint_block']==8 and r['caps']['output_bytes']==256*(1<<20);assert not(recover.OWN/'production_output').exists()and not(recover.OWN/'CHECK_RECEIPT.json').exists()and not(H/'native').exists(),'FRESH_PRODUCTION_ONLY_NO_RETRY';compile(phase_source(),str(SOURCE)+':oneGiB','exec')
 return dict(status='2024_PRODUCTION_ROLE_CHECK_WRAPPER_PREFLIGHT_NOT_FACTOR_PASS',keys=257842,samples=312,full_reference=21052,rss_bytes=1<<30,threads=2,endpoint_block=8,output_bytes=256*(1<<20),prepare_or_expected_calls=0,effects=False)

def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_RUN_REQUIRED'
 with(H/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  s=importlib.util.spec_from_file_location('_original_cross2011_input_phase',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;exec(compile(phase_source(),str(SOURCE)+':oneGiB','exec'),vars(m))
  try:
   for kind in ['compute','check']:m.phase(TASK,kind)
  except BaseException as exc:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='PRODUCTION_PHASE_FAILED_PRESERVE_NO_RETRY',error_type=type(exc).__name__,error=str(exc),effects=False),f,indent=2)
   raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='PRODUCTION_ORIGINAL_STREAMCHECK_NATIVE0_WAIT_ROOT_ADOPTION_NOT_POSTED',formal_increment=0,effects=False),f,indent=2)
if __name__=='__main__':main()
