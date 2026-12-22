"""Replay frozen producer tests to D-only root, with Python project-path audit."""
from pathlib import Path
import json,sys,runpy,os,time
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;C=R.parent/'C_横截面34共享上下文_v36';PROJECT=R.parents[3]
b=json.loads((C/'input_bindings.json').read_text());allowed={Path(x['path']).resolve()for x in b['pure_kernels']};reads=set();writes=set();events=[]
def audit(event,args):
 if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve();mode=args[1];flags=args[2];write=bool(flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
 if not p.is_relative_to(PROJECT):return
 if p.is_relative_to(PROJECT/'.venv-qlib'):return
 if write:
  if not p.is_relative_to(R):raise RuntimeError('D33_WRITE_OUTSIDE_ROOT:'+str(p))
  writes.add(str(p));return
 if not(p.is_relative_to(C)or p.is_relative_to(R)or p in allowed):raise RuntimeError('D33_UNAUTHORIZED_PROJECT_READ:'+str(p))
 reads.add(str(p))
# Pin execution to reviewed public source, without reading pre-existing bytecode.
import importlib.machinery
_original_get_code=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,fullname):
 p=Path(loader.path).resolve()
 if p in allowed or p.is_relative_to(C)or p.is_relative_to(R):return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return _original_get_code(loader,fullname)
importlib.machinery.SourceFileLoader.get_code=source_only
sys.addaudithook(audit);sys.path.insert(0,str(C));sys.argv=[str(C/'test_component.py'),'--output-dir',str(R/'producer_replay_source_only')];started=time.monotonic();exit_code=0
try:runpy.run_path(str(C/'test_component.py'),run_name='__main__')
except BaseException:
 exit_code=1;raise
finally:
 (R/'replay_source_only_audit.json').write_text(json.dumps(dict(exit_code=exit_code,seconds=time.monotonic()-started,project_reads=sorted(reads),writes=sorted(writes),read_scope='Python audit+reviewed pure-code imports; not OS sandbox',paid_data_or_Beta64_reads=0),ensure_ascii=False,indent=2)+'\n')
