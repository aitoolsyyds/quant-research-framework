from pathlib import Path
import ast,importlib.util,json,os,fcntl
H=Path(__file__).absolute().parent;TASK='momvol.final.state.full489677.post'
def main():
 source=H.parent/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_atomic_post_supervisor',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 raw=source.read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,fn);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;exec(compile(code.replace(old,'cap=1<<30'),str(source)+':momvol_post_oneGiB','exec'),vars(m))
 with(H/'supervisor.lock').open('x') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  try:m.phase(TASK,'post')
  except BaseException as e:
   with(H/'FAILED.json').open('x')as f:json.dump(dict(error=repr(e),retry=False),f);raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='MOMVOL_ORIGINAL_ATOMIC_STATE_POST_NATIVE0_AND_READBACK_COMPLETE',factor_usable=False,goal_complete=False),f,indent=2)
if __name__=='__main__':main()
