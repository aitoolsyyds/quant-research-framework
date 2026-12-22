"""Explicit ROOT-only numerical launch; original whole-topology1GiB supervisor."""
from pathlib import Path
import ast,sys,json,os,importlib.util,hashlib
H=Path(__file__).resolve().parent;G=H.parent;TASK='recursive77.109467.20240102'
def main():
 assert sys.argv[1:]==['run'],'ROOT_EXPLICIT_RUN_ONLY';assert(H/'ROOT_COMPUTE_SELECTION.json').is_file(),'WAIT_ROOT_SELECTION_NO_FORMULAS';assert not(H/'native').exists(),'NO_RETRY_OVERWRITE_PARTIAL_SOURCE_SINK'
 sys.path.insert(0,str(H));import recover;recover.preflight()
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
 source=G/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_recursive77_day_phase',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(rss)==1
 sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss
 code=code.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(code,str(source)+':recursive77_full_topology1GiB','exec'),vars(m));m.phase(TASK,'compute')
if __name__=='__main__':main()
