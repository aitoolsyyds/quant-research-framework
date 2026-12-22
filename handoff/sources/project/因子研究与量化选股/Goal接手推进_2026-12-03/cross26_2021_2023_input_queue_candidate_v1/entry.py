"""Original input queue functions, exact new3year native owner and year list."""
from pathlib import Path
from types import FunctionType
import importlib.util
H=Path(__file__).absolute().parent;G=H.parent;Q=G/'cross26_2013_2023_input_queue_candidate_v1'
s=importlib.util.spec_from_file_location('_original_input_queue_entry3',Q/'entry.py');OLD=importlib.util.module_from_spec(s);s.loader.exec_module(OLD)
ns=vars(OLD).copy();ns.update(H=H,YEARS=('2021','2022','2023'))
for name,f in vars(OLD).items():
 if isinstance(f,FunctionType)and f.__globals__ is vars(OLD):ns[name]=FunctionType(f.__code__,ns,f.__name__,f.__defaults__,f.__closure__)
globals().update({k:v for k,v in ns.items()if not k.startswith('__')})
