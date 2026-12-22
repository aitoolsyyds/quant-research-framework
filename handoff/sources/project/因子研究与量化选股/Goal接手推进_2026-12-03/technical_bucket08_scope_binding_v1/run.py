"""Explicit bind/expected/native, using the same v2 phase executor."""
from pathlib import Path
import importlib.util
HERE=Path(__file__).resolve().parent;SHARED=HERE.parent/'technical_generic_scope_execution_v2'
sp=importlib.util.spec_from_file_location('_shared_bucket8_run',SHARED/'run.py');_m=importlib.util.module_from_spec(sp);sp.loader.exec_module(_m);_m.HERE=HERE
if __name__=='__main__':_m.main()
