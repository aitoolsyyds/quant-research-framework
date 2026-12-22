"""Same frozen evidence closure, rebound only to the isolated bucket8 plan."""
from pathlib import Path
import importlib.util,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;GEN=GOAL/'technical_bucket08_scope_binding_v1';SHARED=GOAL/'technical_generic_execution_queue_v1'
# Preload the exact incremental bridge under the canonical import name used by shared evidence.
sp=importlib.util.spec_from_file_location('generic',GEN/'generic.py');_g=importlib.util.module_from_spec(sp);sys.modules['generic']=_g;sp.loader.exec_module(_g)
sp=importlib.util.spec_from_file_location('_shared_bucket8_queue_evidence',SHARED/'evidence.py');_m=importlib.util.module_from_spec(sp);sp.loader.exec_module(_m);_m.HERE=HERE;_m.GEN=GEN;_m.g=_g
for _name in dir(_m):
 if not _name.startswith('_'):globals()[_name]=getattr(_m,_name)
