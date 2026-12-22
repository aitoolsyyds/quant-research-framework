"""ROOT explicit read-only QA, original bounded supervisor, no producer action."""
from pathlib import Path
import ast,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fiscal_partial_recovery/supervise.py'
def main():
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_QA_RUN';assert not(HERE/'native').exists(),'NO_NATIVE_RETRY'
 sys.path.insert(0,str(HERE));import qa
 qa.static();qa.producer_chain()  # Must observe actual completed compute0 before spawn.
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
 sp=importlib.util.spec_from_file_location('_original_firstblock_qa_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=HERE
 node=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";command="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(command)==code.count(rss)==1
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss
 m.ARGV=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'qa.py'),'check'];code=code.replace(cap,'cap=1<<30').replace(command,'command=ARGV').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(code,str(SOURCE)+':firstblock_readonly_QA_total1GiB','exec'),vars(m));m.phase('109467.2024.firstblock.qa.v3','check')
if __name__=='__main__':main()
