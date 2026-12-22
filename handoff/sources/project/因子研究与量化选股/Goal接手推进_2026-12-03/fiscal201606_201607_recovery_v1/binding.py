"""Exact original functions, privately bound paths/import; reject polluted frozen dependency names."""
from pathlib import Path
from types import FunctionType
import builtins,importlib.util,sys
H=Path(__file__).resolve().parent;PIPE=H.parents[1]/'本地自动流水线_2026-12-03';SOURCE=H.parent/'fiscal_partial_recovery/recover.py'
def load_file(path,name):
 path=Path(path)
 if name in sys.modules:
  m=sys.modules[name];assert Path(getattr(m,'__file__','')).resolve()==path.resolve(),'PRIVATE_MODULE_NAME_COLLISION:'+name;return m
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m
 try:spec.loader.exec_module(m)
 except BaseException:sys.modules.pop(name,None);raise
 return m

def guard_original_imports():
 expected={'entry':PIPE/'adapters/entry.py','inventory':PIPE/'adapters/inventory.py','versioned':PIPE/'adapters/author_rule_v2/versioned.py','check_fiscal':PIPE/'adapters/check_fiscal.py','contracts':PIPE/'scheduler_v2/contracts.py'}
 for name,path in expected.items():
  if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==path,'FROZEN_IMPORT_NAME_POLLUTION:'+name

def bound():
 guard_original_imports();m=load_file(SOURCE,'_fiscal606607_original_recovery_v1');mixed=load_file(H/'mixed_compare.py','_fiscal606607_mixed_bridge_v1')
 def exact_import(name,globals=None,locals=None,fromlist=(),level=0):
  if name=='mixed_compare'and level==0:return mixed
  return builtins.__import__(name,globals,locals,fromlist,level)
 ns=dict(vars(m),HERE=H,__builtins__=vars(builtins)|{'__import__':exact_import})
 for name,value in vars(m).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(m):
   clone=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);clone.__kwdefaults__=value.__kwdefaults__;ns[name]=clone
 for name in ['context','compute','independent']:assert ns[name].__code__ is getattr(m,name).__code__
 assert mixed.compare.__module__=='_fiscal606607_original_mixed_compare_v1'
 return ns
