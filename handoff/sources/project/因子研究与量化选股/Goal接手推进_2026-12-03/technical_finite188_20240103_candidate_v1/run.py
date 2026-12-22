"""Exact original phase supervision, one selected validation/replay subprocess."""
from pathlib import Path
import ast,hashlib,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fiscal_partial_recovery/supervise.py'
def main():
 assert len(sys.argv)==2 and sys.argv[1]in['prepare','compute'];kind=sys.argv[1]
 if kind=='compute':assert (HERE/'ROOT_COMPUTE_SELECTION.json').is_file(),'WAIT_ROOT_NO_FORMULAS'
 for ref in json.loads((HERE/'PLAN.json').read_bytes())['source_pins']+json.loads((HERE/'CODE_RELEASE.json').read_bytes())['pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
 assert not(HERE/'native/finite188.109467.20240103'/(kind+'.launch.json')).exists(),'NO_RETRY'
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
 sp=importlib.util.spec_from_file_location('_original_failed_spool_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=HERE
 node=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(rss)==1
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss
 exec(compile(code.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),str(SOURCE)+':spool_no_factor_total1GiB','exec'),vars(m));m.phase('finite188.109467.20240103',kind)
if __name__=='__main__':main()
