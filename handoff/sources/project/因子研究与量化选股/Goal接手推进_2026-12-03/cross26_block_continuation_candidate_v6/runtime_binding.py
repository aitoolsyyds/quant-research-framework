"""One explicitly probed macOS Python launcher alias, never path normalization."""
import os,sys,json,platform,hashlib
from pathlib import Path
from adapter import pin,checked
HERE=Path(__file__).absolute().parent
CANONICAL=str(HERE.parents[2]/'.venv-qlib/bin/python')
ALIAS='/Library/Frameworks/Python.framework/Versions/3.12/Resources/Python.app/Contents/MacOS/Python'

def need(ok,why):
 if not ok:raise ValueError(why)

def file_identity(path):
 p=Path(path);st=p.stat();return dict(requested_path=str(p),resolved_path=str(p.resolve()),file=pin(p),device=st.st_dev,inode=st.st_ino,mode=st.st_mode,symlink=p.is_symlink(),symlink_target=os.readlink(p) if p.is_symlink() else None)

def snapshot():
 return dict(sys_executable=sys.executable,sys_prefix=sys.prefix,sys_base_prefix=sys.base_prefix,sys_version=sys.version,version_info=list(sys.version_info),implementation=dict(name=sys.implementation.name,cache_tag=sys.implementation.cache_tag,version=list(sys.implementation.version),hexversion=sys.hexversion),runtime_argv0=sys.orig_argv[0],canonical_executable=file_identity(CANONICAL),runtime_executable=file_identity(ALIAS))

def binding(invocation):
 b=json.loads(checked(invocation['runtime_binding']).read_text());need(b['schema']=='ROOT_EXACT_PYTHON_LAUNCHER_RUNTIME_BINDING_V1','RUNTIME_BINDING_SCHEMA')
 need(b['canonical_launch_argv0']==CANONICAL and b['runtime_argv0']==ALIAS,'ONLY_EXACT_PROBED_INTERPRETER_ALIAS')
 probe=json.loads(checked(b['probe_observation']).read_text());receipt=json.loads(checked(b['probe_receipt']).read_text())
 need(receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['pid']==probe['pid'] and receipt['argv']==[CANONICAL,'-B','-u',str(HERE/'runtime_probe.py')],'ACTUAL_RUNTIME_PROBE_RECEIPT')
 need(b['probe_program']==pin(HERE/'runtime_probe.py') and b['snapshot']==probe['snapshot'] and b['snapshot']['runtime_argv0']==ALIAS,'EXACT_RUNTIME_PROBE_IDENTITY')
 need(probe['orig_argv']==[ALIAS,'-B','-u',str(HERE/'runtime_probe.py')],'EXACT_RUNTIME_PROBE_SUFFIX')
 # Always rehash both exact executable identities, even metadata-only collector process uses another interpreter.
 need(file_identity(CANONICAL)==b['snapshot']['canonical_executable'] and file_identity(ALIAS)==b['snapshot']['runtime_executable'],'INTERPRETER_FILE_IDENTITY_DRIFT')
 return b

def expected_runtime(launch_argv,invocation):
 b=binding(invocation);need(launch_argv[0]==CANONICAL,'CANONICAL_NATIVE_INTERPRETER')
 runtime=[ALIAS]+launch_argv[1:]
 need(invocation['expected_runtime_argv']==runtime,'FROZEN_RUNTIME_SUFFIX')
 return runtime,b

def assert_runtime(launch_argv,actual_argv,invocation):
 runtime,b=expected_runtime(launch_argv,invocation)
 need(actual_argv==runtime,'ACTUAL_RUNTIME_ARGV_EXACT_ALIAS_AND_SUFFIX')
 need(snapshot()==b['snapshot'],'ACTUAL_RUNTIME_INTERPRETER_IDENTITY')
 return runtime
