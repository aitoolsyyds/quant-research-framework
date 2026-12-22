"""Original queue functions with explicit original prepare reuse, no failed native retry."""
from pathlib import Path
from types import FunctionType
import importlib.util
import api
HERE=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_frozen_finite209_v2_run',api.V2/'run.py');OLD=importlib.util.module_from_spec(s);s.loader.exec_module(OLD)
ns=vars(OLD).copy();ns.update(HERE=HERE,api=api)
for name,fn in vars(OLD).items():
 if isinstance(fn,FunctionType)and fn.__globals__ is vars(OLD):ns[name]=FunctionType(fn.__code__,ns,fn.__name__,fn.__defaults__,fn.__closure__)
original_phase=ns['phase']
def phase(scope,kind):
 if kind=='prepare'and(Path(scope)/'PREPARE_REUSE.json').exists():return api.phase_evidence(scope,'prepare','PREPARED.json')
 return original_phase(scope,kind)
ns['phase']=phase
if __name__=='__main__':ns['main']()
