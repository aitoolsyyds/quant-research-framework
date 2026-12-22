"""Sequential existing native supervisor.phase, AST one-site RSS cap reduction."""
from pathlib import Path
import ast,importlib.util,json,os,sys,fcntl,hashlib
HERE=Path(__file__).resolve().parent
TASK='cross26.bucket37.supplement'
def checked(ref):
 p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'PIN_DRIFT';return p
def preflight():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:checked(ref)
 import supplement as s
 s.context();assert not (HERE/'shared_market').exists() and not (HERE/'EXPECTED_CANDIDATE.json').exists() and not (HERE/'native').exists(),'FRESH_EXECUTION_ONLY'
 return dict(status='PREPARED_ONLY_NO_REAL_EXECUTION',phases=['prepare','expected','verify'],rss_cap=1<<30,threads=2,source='EXISTING_PHASE_OWN_SUBPROCESS_WAIT',production_started=False)
def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_RUN_ARGUMENT_REQUIRED'
 with (HERE/'supervisor.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_original_bucket37_phase',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':bucket37_oneGiB','exec'),vars(s))
  for kind in ['prepare','expected','verify']:
   s.phase(TASK,kind)
   receipt=json.loads((HERE/'native'/TASK/(kind+'.exit.json')).read_bytes());assert receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['reason'] is None
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='SUPPLEMENT_PREPARE_EXPECTED_VERIFY_NATIVE0_NOT_FACTOR_PRODUCTION',formal_increment=0,effects=False),f,indent=2)
if __name__=='__main__':main()
