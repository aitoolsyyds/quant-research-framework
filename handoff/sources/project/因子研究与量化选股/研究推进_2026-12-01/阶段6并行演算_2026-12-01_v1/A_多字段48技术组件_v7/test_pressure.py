import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,math
from native import C
from test_math import compare,fixture
H=Path(__file__).resolve().parent
base=fixture('wave',150);cases={}
cases['exact_flat']={f:[1000. if f=='volume'else 7.]*150 for f in base}
cases['zero_volume']={f:v[:]if f!='volume'else[0.]*150 for f,v in base.items()}
cases['tiny_quote_units']={f:([z*1e-24 for z in v]if f!='volume'else v[:])for f,v in base.items()}
cases['high_offset']={f:([1e15+z for z in v]if f!='volume'else v[:])for f,v in base.items()}
out=[];errs=[]
for sid,c in C.items():
 for name,allcols in cases.items():
  cols={f:allcols[f]for f in c['fields']}
  try:r=compare(sid,cols);out.append({'source_id':sid,'fixture':name,**r});print(sid,name,r['failed_scalars'],flush=True)
  except Exception as e:errs.append({'source_id':sid,'fixture':name,'error':repr(e)});print('ERROR',sid,name,repr(e),flush=True)
(H/'pressure_math_tests.json').write_text(json.dumps({'checks':out,'errors':errs,'input_cases':cases,'tolerance_unchanged':True,'precision':80,'source_diagnostic_retained':True},indent=2)+'\n');print('DONE',len(out),'errors',len(errs),'fails',sum(r['failed_scalars']for r in out),flush=True)
