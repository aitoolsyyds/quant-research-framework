"""Exact frozen mixed comparison under private module names; no arithmetic/oracle copy."""
from pathlib import Path
import importlib.util,sys
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
b.guard_original_imports()
SOURCE=H.parent/'fiscal_partial_recovery/mixed_compare.py';m=b.load_file(SOURCE,'_fiscal606607_original_mixed_compare_v1')
compare=m.compare;validate_manifest=m.validate_manifest
