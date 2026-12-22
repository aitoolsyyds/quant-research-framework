"""Only28 adopted census bindings over the unchanged genericv2 executor."""
from pathlib import Path
import importlib.util,ast,json
HERE=Path(__file__).resolve().parent;SHARED=HERE.parent/'technical_generic_scope_execution_v2'
sp=importlib.util.spec_from_file_location('_shared_generic_for_old27_30',SHARED/'generic.py');_g=importlib.util.module_from_spec(sp);sp.loader.exec_module(_g);_g.HERE=HERE
raw=(SHARED/'generic.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='bind');code=ast.get_source_segment(raw,node)
old="inventory['status']=='READY_METADATA_ONLY' and bucket not in [8,27,30,44]";assert code.count(old)==1
code=code.replace(old,"inventory['status']=='READY_METADATA_ONLY' and bucket in [27,30] and year in list(map(str,range(2010,2024)))")
# Labels refer to this separate28-scope admission; no mathematical site changes.
assert code.count('SCOPE_NOT_IN_960_READY_PLAN')==code.count('EXACT_960_PLAN_SCOPE_METADATA_BOUND_BEFORE_QUOTES')==1
code=code.replace('SCOPE_NOT_IN_960_READY_PLAN','SCOPE_NOT_IN_ADOPTED_28_OLDYEAR_PLAN').replace('EXACT_960_PLAN_SCOPE_METADATA_BOUND_BEFORE_QUOTES','EXACT_28_OLDYEAR_CENSUS_SCOPE_BOUND_BEFORE_QUOTES')
exec(compile(code,str(SHARED/'generic.py')+':28_adopted_oldyear_admission_only','exec'),vars(_g))
_original_verify=_g.verify_binding

def verify_binding(own):
 scope=_original_verify(own)
 _g.need(scope['bucket']in[27,30]and scope['year']in list(map(str,range(2010,2024))),'OLDYEAR28_ONLY_NO_NAMESPACE2_SCOPE')
 n=641563 if scope['bucket']==27 else 641950
 targets=json.loads((own/'TARGETS.json').read_bytes())['targets'];_g.need(str(n)not in targets,'ADDED_AXIS_NATIVE_MUST_HAVE_NO_TARGET')
 return scope
_g.verify_binding=verify_binding
for _name in dir(_g):
 if not _name.startswith('_'):globals()[_name]=getattr(_g,_name)
