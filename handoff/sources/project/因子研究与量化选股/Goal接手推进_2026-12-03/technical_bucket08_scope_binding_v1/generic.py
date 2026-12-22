"""Incremental bucket8 plan over unchanged shared v2 executor, not a second framework."""
from pathlib import Path
import importlib.util,ast
HERE=Path(__file__).resolve().parent;SHARED=HERE.parent/'technical_generic_scope_execution_v2'
sp=importlib.util.spec_from_file_location('_shared_generic_for_bucket8',SHARED/'generic.py');_g=importlib.util.module_from_spec(sp);sp.loader.exec_module(_g);_g.HERE=HERE
# Only the metadata plan admission guard changes: this separate16-scope plan accepts bucket8.
raw=(SHARED/'generic.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='bind');code=ast.get_source_segment(raw,node);old="inventory['status']=='READY_METADATA_ONLY' and bucket not in [8,27,30,44]";assert code.count(old)==1;code=code.replace(old,"inventory['status']=='READY_METADATA_ONLY' and bucket==8")
exec(compile(code,str(SHARED/'generic.py')+':bucket8_incremental_metadata_admission','exec'),vars(_g))
for _name in dir(_g):
 if not _name.startswith('_'):globals()[_name]=getattr(_g,_name)
