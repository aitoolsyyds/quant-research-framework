"""Original bounded native supervisor for conversion-only validation."""
from pathlib import Path
import ast,hashlib,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fiscal_partial_recovery/supervise.py'
def main():
 assert sys.argv[1:]==['run'],'EXPLICIT_CONVERSION_RUN';assert not(HERE/'native').exists(),'NO_NATIVE_RETRY'
 for ref in json.loads((HERE/'CODE_RELEASE.json').read_bytes())['pins']+json.loads((HERE/'PLAN.json').read_bytes())['source_pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'PRESPAWN_SOURCE_RELEASE_DRIFT'
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
 sp=importlib.util.spec_from_file_location('_original_conversion_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=HERE
 node=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";command="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(cap)==code.count(command)==1
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe
 m.CURRENT_SUPERVISOR_RSS=observe.current_rss
 rss='rss=group_rss().get(child.pid,0)';assert code.count(rss)==1
 m.ARGV=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'convert.py')];exec(compile(code.replace(cap,'cap=1<<30').replace(command,'command=ARGV').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),str(SOURCE)+':conversion_only_total_topology1GiB','exec'),vars(m));m.phase('existing.output.dayassembly','convert')
if __name__=='__main__':main()
