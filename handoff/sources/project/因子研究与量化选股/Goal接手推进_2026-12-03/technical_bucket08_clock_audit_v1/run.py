from pathlib import Path
import sys,os,ast,fcntl,json,importlib.util
from recover import pin,checked,doc,HERE,BASE
TASK='technical.bucket08.clock.qa'
def main():
 assert sys.argv[1:]==['run']
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
 for ref in doc(HERE/'SOURCE_PINS.json').values():checked(ref)
 with (HERE/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  source=BASE/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_clock08_existing_supervisor',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=HERE
  node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':clock08_oneGiB','exec'),vars(m))
  for phase in ['audit','sidecar']:m.phase(TASK,phase)
  with (HERE/'TERMINAL.json').open('x')as f:json.dump(dict(status='REAL790079_CLOCK_AUDIT_AND_SIDECAR_NATIVE0_NOT_CONTROLLER_ADOPTED',audit=pin(HERE/'AUDIT.json'),sidecar=pin(HERE/'SIDECAR.json'),formal_credit=0,factor_calls=0),f,ensure_ascii=False,indent=2)
if __name__=='__main__':main()
