"""One explicit phase per invocation; numerical and cold phases never overlap."""
from pathlib import Path
import ast,sys,os,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;TASK='recursive77.109467.block248.three_dates'
def main():
 assert len(sys.argv)==2 and sys.argv[1]in ['compute','storage'],'EXPLICIT_SINGLE_PHASE';kind=sys.argv[1]
 sys.path.insert(0,str(H));import recover;p=recover.preflight();recover.selection(kind,p)
 assert not(H/'native'/TASK/(kind+'.launch.json')).exists(),'NO_PHASE_RETRY'
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
 source=G/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_block248_original_phase',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert text.count(cap)==text.count(rss)==1
 sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss;text=text.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(text,str(source)+':block248_separate_phase_total1GiB','exec'),vars(m));m.phase(TASK,kind)
if __name__=='__main__':main()
