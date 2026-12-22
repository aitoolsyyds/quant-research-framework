"""Original v2 functions bound to v3 api and scope only."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys
import api
HERE=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_frozen_finite209_v2_recover',api.V2/'recover.py');OLD=importlib.util.module_from_spec(s);s.loader.exec_module(OLD)
ns=vars(OLD).copy();ns.update(api=api,HERE=HERE)
for name,fn in vars(OLD).items():
 if isinstance(fn,FunctionType)and fn.__globals__ is vars(OLD):
  ns[name]=FunctionType(fn.__code__,ns,fn.__name__,fn.__defaults__,fn.__closure__)
globals().update({k:v for k,v in ns.items()if k in ['scope_plan','prepare','compute','storage','main']})
# Scope launcher sets HERE after import; bind all cloned globals to that exact scope at entry.
def main():
 ns['HERE']=HERE;return ns['main']()
if __name__=='__main__':main()
