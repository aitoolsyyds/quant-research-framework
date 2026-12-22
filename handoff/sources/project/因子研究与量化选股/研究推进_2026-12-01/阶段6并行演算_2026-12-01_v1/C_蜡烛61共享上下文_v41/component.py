"""S02 candle-only overlay of existing C39 supplied context and pure kernels."""
from pathlib import Path
import importlib.util,sys,json
H=Path(__file__).resolve().parent;BASE=H.parent/'C_有限窗口135共享上下文_v39'
CLASSIFICATION_NOTES=[]
# A single minimal entry for this overlay's four known metadata artifacts. Unknown
# material is noted/skipped, never inferred safe from a .json suffix.
def public_metadata(name):
 files={'routes':'routes61.json','dependencies':'actual_OHLC_dependencies.json','runtime':'runtime_additions.json','settings':'settings_contract.json'}
 if name not in files:CLASSIFICATION_NOTES.append({'name':name,'status':'UNKNOWN_MATERIAL_SKIPPED_WITHOUT_OPEN'});return None
 return json.loads((H/files[name]).read_text())
SPEC=public_metadata('routes');DEPS=public_metadata('dependencies');ADDITIONS=public_metadata('runtime')
s=importlib.util.spec_from_file_location('_frozen_c39_for_candle_context',BASE/'component.py');frozen=importlib.util.module_from_spec(s);sys.modules[s.name]=frozen;s.loader.exec_module(frozen)
frozen.ROUTES={r['_sid']:r for r in SPEC['routes']};frozen.SPEC=SPEC
frozen.PINS.update({r['path']:r for r in ADDITIONS})
frozen.VERSION='S02_SUPPLIED_ARTIFICIAL_CANDLE_CONTEXT_1'
original_technical=frozen.technical
original_emit=frozen.emit

def candle_emit(route,ctx,value,state,component=None,unit='declared integer candle event code'):
 row=original_emit(route,ctx,value,state,component,unit)
 # Both compiled native candle ABIs use int output; rickshaw explicit predicate also
 # returns int. Component names like outReal do not override that declaration.
 row['scalar_kind']='integer'
 return row
frozen.emit=candle_emit

def candle_technical(route,ctx):
 g=SPEC['groups'][route['group']]
 if g['technical_kind']!='v4':return original_technical(route,ctx)
 d=route['source_entry'];n=d['container_bars'];t=ctx.q['index'];start=t-n+1;components=route['outputs']
 if start<0:return[candle_emit(route,ctx,None,'INSUFFICIENT_MINIMUM_HISTORY',c)for c in components]
 actual=DEPS[route['_sid']]['actual_fields'];ctx.leafs({f:range(start,t+1)for f in actual})
 if ctx.held:return[candle_emit(route,ctx,None,'HELD_TYPED_DEPENDENCY',c)for c in components]
 if ctx.nulls:return[candle_emit(route,ctx,None,'KNOWN_NULL_REQUIRED_CANDLE_FIELD',c)for c in components]
 cols={f:[ctx.get(f,i,False)for i in range(start,t+1)]for f in['open','high','low','close']}
 # Ignored ABI arrays remain NaN, never zero-imputed. The fixed source's actual
 # dereferences/threshold fields were checked above; unused fields cannot veto it.
 cols={f:[float('nan')if v is None else v for v in xs]for f,xs in cols.items()}
 if route['primary_lane']=='project_exact':
  op=frozen.module('_s02_rickshaw',Path(g['folder'])/'rickshaw_project.py');value=op.evaluate(cols)['raw']
 else:
  native=frozen.module('_s02_candle_native',frozen.checked(g['operator']));begin,vals=native.call(route['_sid'],cols);assert begin==d['lookback']and len(vals)==1;value=vals[-1]
 return[candle_emit(route,ctx,value,'VALID',components[0],d.get('units','integer candle event code'))]
frozen.technical=candle_technical
request=frozen.request

def calculate(req,context):
 answer=frozen.calculate(req,context);answer['scope']='61_ARTIFICIAL_SELECTED_CANDLE_CASES_NOT_ALL_SETTINGS_OR_PATTERNS'
 return answer
