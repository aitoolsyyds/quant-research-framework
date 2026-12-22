from pathlib import Path
import ast,importlib.util,json,hashlib,sys,os,fcntl
HERE=Path(__file__).resolve().parent;TASK='momrev.final.state.full489677'
def main():
 for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
 assert sys.argv[1:]==['run']
 with (HERE/'supervisor.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_fam_lag_original_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':fam_lag_oneGiB','exec'),vars(s))
  for phase in ['collect','expected','produce','check']:s.phase(TASK,phase)
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='FULL489677_MOMREV_CANONICAL_STATE_PHASES_NATIVE0_PENDING_ROOT_ADOPTION',formal_credit=0,final_factor_certified=False),f,indent=2)
if __name__=='__main__':main()
