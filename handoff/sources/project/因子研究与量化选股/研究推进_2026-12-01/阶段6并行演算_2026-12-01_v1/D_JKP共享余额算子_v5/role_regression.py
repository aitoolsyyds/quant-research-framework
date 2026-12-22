import importlib,json,sys
from fractions import Fraction as F
revision='--v5-1'in sys.argv
op=importlib.import_module('operators_v5_1'if revision else'operators');ctx=importlib.import_module('context_v5_1'if revision else'context')
row={f:{'value':F(v)if v is not None else None,'state':'VALID'if v is not None else'SOURCE_MISSING','refs':({'field':f},)}for f,v in {'assetsc':None,'inventory':4,'receivables':2,'cashneq':8,'assets':100,'liabilitiesc':10}.items()}
results=[]
for name in ['inv_act','rec_act','ca_cl']:
 try:op.calculate(name,ctx.PurposeContext({100:row},100),13);raise AssertionError('expected NULL or held')
 except op.InputIssue as e:
  expected='HELD_UNBOUND_HELPER_FALLBACK_assetsc'if name=='ca_cl'else'SOURCE_MISSING_RAW_ROLE'
  assert e.code.startswith(expected),(name,e.code,expected)
  results.append({'name':name,'code':e.code,'other_components_present':True,'PASS':True})
print(json.dumps({'status':'PASS','checks':len(results),'results':results}))
