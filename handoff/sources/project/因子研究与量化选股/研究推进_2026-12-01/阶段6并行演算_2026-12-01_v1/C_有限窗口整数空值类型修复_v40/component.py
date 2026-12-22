"""Declared-component type-only overlay; numerical C39 stays byte-for-byte frozen."""
from pathlib import Path
import importlib.util,sys
BASE=Path(__file__).resolve().parent.parent/'C_有限窗口135共享上下文_v39'
spec=importlib.util.spec_from_file_location('_c39_numerics_for_type_overlay',BASE/'component.py')
frozen=importlib.util.module_from_spec(spec);sys.modules[spec.name]=frozen;spec.loader.exec_module(frozen)
# Only explicitly declared int components in the two authorized routes are patched.
# No runtime value / None inference and no integer coercion of the numerical value.
DECLARED_KINDS={}
for sid in ['TALIB::FRACTAL','TALIB::SQZMOM']:
 route=frozen.ROUTES[sid];entry=route['source_entry']
 for component,typ in zip(entry['outputs'],entry['output_types']):
  if typ=='int':DECLARED_KINDS[route['route_id'],component]='integer'
request=frozen.request

def calculate(req,context):
 result=frozen.calculate(req,context)
 for row in result['rows']:
  key=row['route_id'],row['component_id']
  if key in DECLARED_KINDS:row['scalar_kind']=DECLARED_KINDS[key]
 return result
