"""Original bounded QA native supervision; no producer entry."""
from pathlib import Path
import ast,json,os,sys,hashlib,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='failed.spool.109467.2024.12.31.original4'
def main():
 assert sys.argv[1:]==['run'],'EXPLICIT_QA_ONLY';assert not(H/'native').exists(),'NO_NATIVE_RETRY'
 for ref in json.loads((H/'PLAN.json').read_text())['pins']+json.loads((H/'CODE_RELEASE.json').read_text())['pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256'],'PIN_DRIFT'
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
 sp=importlib.util.spec_from_file_location('_failed_spool_original_QA_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 node=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";command="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(command)==code.count(rss)==1
 sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss;m.ARGV=[str(G.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(H/'qa.py'),'check'];code=code.replace(cap,'cap=1<<30').replace(command,'command=ARGV').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()');exec(compile(code,str(SOURCE)+':failed_original_day_QA_total1GiB','exec'),vars(m));m.phase(TASK,'check')
if __name__=='__main__':main()
