"""Original oneGiB supervisor with exact frozen direct-validation argv only."""
from pathlib import Path
import ast,importlib.util,json,hashlib,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;TASK='cross26.2011.bucket00.failedprefix.validation'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,r):
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
def main():
 b=json.loads((H/'ROOT_BINDING.json').read_bytes())
 for r in b['pins']:assert pin(r['path'])==r,'PIN_DRIFT'
 plan=json.loads(Path(b['plan']['path']).read_bytes());argv=plan['validation_invocation']['expected_validation_argv'];assert argv==b['argv']
 assert not Path(plan['validation_invocation']['target']).exists()
 source=Path(b['supervisor']['path']);sp=importlib.util.spec_from_file_location('_original_failedprefix_supervisor',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H;m.EXACT_ARGV=argv
 node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node)
 old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;code=code.replace(old,'cap=1<<30')
 old="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(old)==1;code=code.replace(old,'command=EXACT_ARGV')
 exec(compile(code,str(source)+':exact_direct_failedprefix_check','exec'),vars(m))
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:m.phase(TASK,'check')
  except BaseException as e:save(H/'FAILED.json',dict(error=repr(e),formal_credit=0));raise
  proof=Path(plan['validation_invocation']['target'])/'PAIR_VALIDATION.json';r=json.loads(proof.read_bytes());exit=json.loads((H/'native'/TASK/'check.exit.json').read_bytes())
  assert r['validation_pid']==exit['pid']and r['full_year_pass']is False and r['offsets']==list(range(0,128,8))
  save(H/'TERMINAL.json',dict(status='ORIGINAL_PARTIAL_CHECK_NATIVE0_WAIT_ROOT_INHERITANCE_ADOPTION',proof=pin(proof),exit=pin(H/'native'/TASK/'check.exit.json'),full_year_pass=False,formal_credit=0))
if __name__=='__main__':main()
