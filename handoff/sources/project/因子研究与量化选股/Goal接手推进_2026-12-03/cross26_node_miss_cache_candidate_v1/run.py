"""Explicit ROOT-only future numerical phases; metadata/test never call execute."""
from pathlib import Path
import ast,fcntl,importlib.util,os,sys,json,subprocess
import cache,probe
HERE=Path(__file__).resolve().parent;G=HERE.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py'
def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','tests','baseline','coldhit'];mode=sys.argv[1];plan=probe.metadata()
 if mode=='preflight':print('PINS_AND_UNATTEMPTED_BUCKET04_GOLD_SCOPE_ONLY_NO_RUNTIME_NO_FACTOR');return
 if mode=='tests':subprocess.run([sys.executable,'-B',str(HERE/'tests.py')],check=True);return
 with (HERE/'writer.lock').open('a')as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(HERE/'native'/('cache037.'+mode)/(mode+'.launch.json')).exists(),'NO_RETRY'
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
  spec=importlib.util.spec_from_file_location('_node_cache_original_supervision',SOURCE);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=HERE
  text=SOURCE.read_text();node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(text,node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';command="str(HERE/'recover.py')";assert code.count(cap)==code.count(rss)==code.count(command)==1
  sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.PARENT_RSS=observe.current_rss
  exec(compile(code.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+PARENT_RSS()').replace(command,"str(HERE/'probe.py')"),str(SOURCE)+':node_cache_fulltree1GiB','exec'),vars(m));m.phase('cache037.'+mode,mode)
if __name__=='__main__':main()
