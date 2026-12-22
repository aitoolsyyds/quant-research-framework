"""Original56 exact state transition code; only dependency truth changes to adopted unknown-producer/check0."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_fiscal606607_orphan_api_v1',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
def namespace():
 old=a.original_restore;ns=dict(vars(old),H=H,recovery_dependency=a.state_dependency)
 for name,value in vars(old).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(old)and name!='recovery_dependency':
   clone=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);clone.__kwdefaults__=value.__kwdefaults__;ns[name]=clone
 for name in ['validate_rows','collect','restore_one','main']:assert ns[name].__code__ is getattr(old,name).__code__
 return ns
if __name__=='__main__':namespace()['main']()
