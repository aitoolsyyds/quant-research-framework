"""Original queue code objects, isolated v2 owner, phase and API bindings."""
from types import FunctionType
import api
OLD=api.load(api.V1/'run.py','_frozen_v1_recursive_queue');ns=vars(OLD).copy();ns.update(H=api.H,G=api.G,api=api)
for n,f in vars(OLD).items():
 if isinstance(f,FunctionType)and f.__globals__ is vars(OLD):ns[n]=FunctionType(f.__code__,ns,f.__name__,f.__defaults__,f.__closure__)
ns['phase']=FunctionType(OLD.phase.__code__,OLD.phase.__globals__|dict(HERE=api.H,api=api),OLD.phase.__name__,OLD.phase.__defaults__,OLD.phase.__closure__)
if __name__=='__main__':ns['main']()
