"""Relocate only newly generated artifacts; frozen context/pins remain authoritative."""
from pathlib import Path
import importlib.util,ast,json
HERE=Path(__file__).resolve().parent
FROZEN=HERE.parent/'cross26_bucket37_supplement_v1'
def load(name):
 spec=importlib.util.spec_from_file_location(name,FROZEN/'supplement.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m
_control=load('_bucket37_frozen_control');_execution=load('_bucket37_relocated_artifacts')
# Isolate the exact original prepare_data AST; only its erroneous calendar literal changes.
raw=(FROZEN/'supplement.py').read_text()
node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='prepare_data')
code=ast.get_source_segment(raw,node)
old="calendar[-1]['period_id']=='2010-12-31'"
assert code.count(old)==1
code=code.replace(old,"calendar[-1]['period_id']=='2011-01-03'")
exec(compile(code,str(FROZEN/'supplement.py')+':exact_pinned_calendar_last_fix','exec'),vars(_execution))
_execution.HERE=HERE
_execution.context=_control.context
# Preserve original function globals; only output HERE and context provider are rebound.
for _name in dir(_execution):
 if not _name.startswith('_') and _name!='HERE':globals()[_name]=getattr(_execution,_name)
