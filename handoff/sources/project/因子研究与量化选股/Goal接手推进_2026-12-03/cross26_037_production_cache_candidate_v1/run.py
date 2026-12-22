"""Explicit original native phases only; compute/check await ROOT review."""
from pathlib import Path
import ast,fcntl,importlib.util,os,sys,json
import recover,integration
HERE=integration.HERE;G=HERE.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py'
def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','tests','tests_v2','compute','check'];kind=sys.argv[1];p=recover.metadata()
 if kind=='preflight':
  _,_,proof=integration.compiled_segment(p);assert proof==recover.doc(HERE/'AST_PROOF.json');print('037_ONLY_TWO_BLOCK_METADATA_AND_REVERSE_AST_PREFLIGHT0_NO_FACTOR');return
 with (HERE/'writer.lock').open('a')as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(HERE/'native'/p['task']/(kind+'.launch.json')).exists(),'NO_RETRY'
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
  m=integration.load(SOURCE,'_037_cache_original_supervise');m.HERE=HERE;raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');source=ast.get_source_segment(raw,node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert source.count(cap)==source.count(rss)==1
  sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.PARENT_RSS=observe.current_rss
  exec(compile(source.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+PARENT_RSS()'),str(SOURCE)+':037_only_complete_tree1GiB','exec'),vars(m));m.phase(p['task'],kind)
if __name__=='__main__':main()
