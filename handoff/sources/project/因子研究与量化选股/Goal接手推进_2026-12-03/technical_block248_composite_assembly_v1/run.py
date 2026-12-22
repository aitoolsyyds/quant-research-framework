"""ROOT explicit storage-only native phase, original total1GiB/2threads."""
from pathlib import Path
import ast,sys,os,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;TASK='composite.block248.109467'
def main():
 assert sys.argv[1:]==['run']and(H/'ROOT_COMPOSITE_SELECTION.json').is_file(),'ROOT_EXPLICIT_STORAGE_SELECTION';assert not(H/'native').exists(),'NO_NATIVE_RETRY'
 sys.path.insert(0,str(H));import recover
 for ref in recover.doc(H/'PLAN.json')['source_pins']+recover.doc(H/'CODE_RELEASE.json')['pins']:recover.checked(ref)
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
 source=G/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_composite_storage_phase',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert text.count(cap)==text.count(rss)==1
 sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss;text=text.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(text,str(source)+':composite_storage_total1GiB','exec'),vars(m));m.phase(TASK,'assemble')
if __name__=='__main__':main()
