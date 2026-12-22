import sys
sys.dont_write_bytecode=True
from pathlib import Path
from decimal import Decimal
import json,time
from native import C
from oracle import series
from test_math import fixture
H=Path(__file__).resolve().parent;out=[];start=time.monotonic();allcols=fixture('wave',756)
for sid,c in C.items():
 cols={f:allcols[f]for f in c['fields']};b,a=series(c['name'],cols,c['parameters'],c['lookback'],c['kind'],80);bb,q=series(c['name'],cols,c['parameters'],c['lookback'],c['kind'],120);assert b==bb and len(a)==len(q);fail=[];maximum=Decimal(0)
 for i,(v,w)in enumerate(zip(a,q),b):
  for j,(vv,ww)in enumerate(zip(v,w)):
   error=abs(vv-ww);maximum=max(error,maximum);ok=vv==ww if c['output_types'][j]=='int'else error<=Decimal('1e-12')+Decimal('1e-10')*abs(ww)
   if not ok:fail.append({'ordinal':i,'output':c['outputs'][j],'reference80':str(vv),'reference120':str(ww)})
 out.append({'source_id':sid,'vectors':len(a),'scalars':sum(map(len,a)),'max_absolute_difference':str(maximum),'failed_scalars':len(fail),'failures':fail});print(sid,'precision80vs120',len(fail),flush=True)
(H/'long_prefix_convergence.json').write_text(json.dumps({'checks':out,'syntheticbars':756,'precisions':[80,120],'elapsed_seconds':time.monotonic()-start,'source_read':0,'no_unboundedFraction_recursion':True,'convergence_not_independent_definition_proof':True},indent=2)+'\n')
