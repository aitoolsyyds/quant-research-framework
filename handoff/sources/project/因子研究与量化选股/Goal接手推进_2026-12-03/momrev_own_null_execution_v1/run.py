from pathlib import Path
import ast,importlib.util,json,hashlib,os,fcntl,traceback
H=Path(__file__).resolve().parent;TASK='momrev.own.null.bucket00.batch00'
def main():
 for r in json.loads((H/'RELEASE.json').read_text())['pins']:
  p=Path(r['path']);assert p.stat().st_size==r['bytes']and hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
 with (H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  source=H.parent/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_momrev_original_native_supervisor',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
  node,=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':momrev_single_GiB', 'exec'),vars(m))
  try:
   for kind in ['tests','prepare','expected','produce','check','readback']:m.phase(TASK,kind)
   status='BOUNDED_BUCKET00_PREPARE_BATCH00_CHECK_NATIVE0_NOT_FINAL_FACTOR_NOT_POSTED'
  except BaseException:
   with (H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='NATIVE_FAILURE_PRESERVED_NO_AUTORETRY',traceback=traceback.format_exc(),formal_credit=0),f,indent=2)
   raise
  with (H/'TERMINAL.json').open('x')as f:json.dump(dict(status=status,formal_credit=0,final_factor_certified=False),f,indent=2)
if __name__=='__main__':main()
