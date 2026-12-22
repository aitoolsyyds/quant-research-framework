import sys
sys.dont_write_bytecode=True
from pathlib import Path
import math,json,hashlib
from decimal import Decimal
H=Path(__file__).resolve().parent;B=H.parent;sys.path.append(str(B))
from oracle import old,series,stc
from native import C,call
from test_math import equal
c=C['TALIB::STC'];out=[]
fixtures={'wave':[100+math.sin(i*.17)*5+math.cos(i*.047)*3+i*.013 for i in range(180)],'up':[float(i+1)for i in range(180)],'down':[float(200-i)for i in range(180)],'flat':[7.]*180,'zero':[0.]*180,'jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)]}
for name,x in fixtures.items():
 b,a=old.series('stc',x,c['parameters'],c['lookback'],c['kind']);bb,q=series('stc',x,c['parameters'],c['lookback'],c['kind']);assert b==bb and len(a)==len(q);fails=[]
 for i,(v,w)in enumerate(zip(a,q),b):
  if abs(v[0]-w[0])>Decimal('1e-12')+Decimal('1e-10')*abs(v[0]):fails.append(i)
 out.append({'fixture':name,'vectors':len(a),'exactFraction_vs_bounded100_failed':fails});assert not fails,(name,fails)
import time
start=time.monotonic();x=[100+math.sin(i*.17)*5+math.cos(i*.047)*3+i*.013 for i in range(756)]
b,a=stc(x,c['parameters'],100);bb,q=stc(x,c['parameters'],140);diffs=[abs(v[0]-w[0])for v,w in zip(a,q)];assert b==bb and len(a)==689 and all(e<=Decimal('1e-12')+Decimal('1e-10')*abs(v[0])for e,v in zip(diffs,q))
(H/'long_prefix_convergence.json').write_text(json.dumps({'synthetic756bars':True,'exactFractionEMA_thenDecimal_precisions':[100,140],'vectors':len(a),'max_absolute_difference':str(max(diffs)),'elapsed_seconds':time.monotonic()-start,'source_rows_read':0,'formula_window_seed_unchanged':True},indent=2)+'\n')
(H/'reference_equivalence_tests.json').write_text(json.dumps({'checks':out,'old_fullFraction_exact_answer':'frozenv6oracle; retained for180barfixtures only','new_decimal100_stage_afterexactFractionEMA':True,'tolerances_unchanged':True},indent=2)+'\n');print('6STC sequences',sum(r['vectors']for r in out),'exactFraction answer comparisons pass')
