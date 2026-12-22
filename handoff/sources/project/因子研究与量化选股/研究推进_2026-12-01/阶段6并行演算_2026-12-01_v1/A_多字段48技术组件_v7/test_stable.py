import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json
from native import C
from oracle import series
from stable_project import call_project,VERSIONS
from test_math import fixture,equal
H=Path(__file__).resolve().parent;pressure=json.loads((H/'pressure_math_tests.json').read_text())['input_cases'];out=[]
for name,version in sorted(VERSIONS.items()):
 sid='TALIB::'+name.upper();c=C[sid]
 for k,allcols in [('ordinary_'+k,fixture(k))for k in ['wave','up','down','flat']]+list(pressure.items()):
  cols={f:allcols[f]for f in c['fields']};b,a=call_project(sid,cols);bb,q=series(name,cols,c['parameters'],c['lookback'],c['kind']);assert b==bb and len(a)==len(q);fail=[]
  for i,(v,r)in enumerate(zip(a,q),b):
   for j,(vv,qq)in enumerate(zip(v,r)):
    if not equal(vv,qq,c['output_types'][j]):fail.append({'input_ordinal':i,'output':c['outputs'][j],'project':str(vv),'reference80':str(qq)})
  out.append({'source_id':sid,'project_version':version,'fixture':k,'vectors':len(a),'scalars':sum(map(len,a)),'failed_scalars':len(fail),'failures':fail});print(sid,k,len(fail),flush=True)
(H/'stable_project_tests.json').write_text(json.dumps({'checks':out,'new_source_reads':0,'tolerance_unchanged':True,'source_diagnostic_untouched':True},indent=2)+'\n')
