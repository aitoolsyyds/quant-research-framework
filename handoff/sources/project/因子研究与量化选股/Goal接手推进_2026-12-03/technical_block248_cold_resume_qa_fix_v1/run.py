"""ROOT explicit read-only coldQA under original total1GiB/2threads supervision."""
from pathlib import Path
import ast,importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent;TASK='composite.block248.cold.resume.original4'
def main():
 assert sys.argv[1:]==['run']and(H/'ROOT_COLD_QA_SELECTION.json').is_file(),'ROOT_REVIEWED_COLD_QA_ONLY';assert not(H/'native').exists(),'NO_RETRY'
 sys.path.insert(0,str(H));import recover
 for r in recover.doc(H/'PLAN.json')['pins']+recover.doc(H/'CODE_RELEASE.json')['pins']:recover.checked(r)
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
 source=G/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_original_composite_readonly_cold_QA_phase',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
 node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(rss)==1
 sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss;code=code.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(code,str(source)+':readonly_coldQA_total1GiB','exec'),vars(m));m.phase(TASK,'check')
if __name__=='__main__':main()
