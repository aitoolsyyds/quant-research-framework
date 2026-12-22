"""Original supervisor with exact ROOT-bound direct V6collect argv. No preparation/post implicit."""
from pathlib import Path
import ast,json,os,sys,fcntl,importlib.util
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6';sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need

def main():
 release=doc(json.loads((H/'ROOT_COLLECT_RELEASE_REF.json').read_text()));need(release['candidate_release']==pin(H/'RELEASE.json'),'ROOT_SELECTED_COLLECT_CANDIDATE')
 for ref in doc(release['candidate_release'])['pins']:checked(ref)
 dispatch=doc(release['dispatch']);plan=doc(dispatch['collect_plan']);wrapper=Path(dispatch['argv'][-2]);target=Path(dispatch['argv'][-1])
 need(json.loads(wrapper.read_text())==dispatch['collect_plan'] and dispatch['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',str(wrapper),str(target)] and not target.exists(),'EXACT_FRESH_V6_FULLCOLLECT_ENTRY')
 source=checked(release['supervisor']);spec=importlib.util.spec_from_file_location('_original_composite_fullcollect_supervisor',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=H;m.EXACT_ARGV=dispatch['argv']
 raw=source.read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,fn)
 for old,new in {"cap=(3 if kind=='compute' else 2)*(1<<30)":'cap=1<<30',"command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]":'command=EXACT_ARGV'}.items():need(code.count(old)==1,'EXACT_SUPERVISOR_SITE');code=code.replace(old,new)
 exec(compile(code,str(source)+':composite_fullcollect_direct','exec'),vars(m))
 with(H/'collect.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  m.phase('cross26.2011.bucket00.composite.fullcheck','check')
if __name__=='__main__':main()
