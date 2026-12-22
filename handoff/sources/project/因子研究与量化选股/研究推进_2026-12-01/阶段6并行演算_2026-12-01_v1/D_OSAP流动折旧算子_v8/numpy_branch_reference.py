"""Independent artificial IEEE arithmetic and literal NULL mask reference.
Not a native Polars execution; source lines separately bound in contract.
"""
import json,sys
from pathlib import Path
from fractions import Fraction as F
import numpy as np,pandas as pd
from operators import calculate
from source_panel import Panel,Cell,Issue
P=Path(__file__).resolve().parent
checks=[]
def level(a,b):
 if a is None or b is None:return None
 with np.errstate(all='ignore'):value=np.float64(a)/np.float64(b)
 return None if np.isnan(value)else value
for a,b,c,d in[(0,0,60,50),(80,0,0,0),(0,40,0,50),(80,0,60,50),(80,40,60,0),(80,40,60,50),(None,40,60,50)]:
 current,old=level(a,b),level(c,d)
 if current is None or old is None:want=0;kind='VALUE'
 else:
  with np.errstate(all='ignore'):want=(current-old)/old
  kind='HELD_NAN'if np.isnan(want)else'HELD_INFINITY'if np.isinf(want)else'VALUE'
 grid={}
 for m in range(88,101):
  vals={'assetsc':a if m==100 else c,'liabilitiesc':b if m==100 else d,'cashneq':None,'receivables':None,'inventory':None,'payables':None}
  grid[m]={k:Cell(None if v is None else F(v),'SOURCE_MISSING'if v is None else'VALID',({'reportperiod':str(m),'field':k},))for k,v in vals.items()}
 ctx=Panel(grid,100,'pchcurrat')
 try:
  got=calculate('pchcurrat',ctx);assert kind=='VALUE'and abs(float(got)-want)<1e-12
 except Issue as e:assert(kind=='HELD_NAN'and e.code=='HELD_SOURCE_NONFINITE_NAN')or(kind=='HELD_INFINITY'and e.code=='HELD_SOURCE_NONFINITE_INFINITY'),(kind,e.code)
 checks.append({'artificial_levels':[a,b,c,d],'reference_kind':kind,'reference_value':float(want)if kind=='VALUE'else None,'match':True})
# Literal pandas simultaneous missing/lagged signal update, distinct from sequential mutation.
frame=pd.DataFrame({'act':[80.]*25,'inv':[20.]*25,'lct':[0.]*25})
with np.errstate(all='ignore'):
 quick=pd.Series(np.where(frame.lct.eq(0),np.nan,(frame.act-frame.inv)/frame.lct));lag=quick.shift(12);signal=pd.Series(np.where(quick.isna()|lag.isna()|lag.eq(0),np.nan,(quick-lag)/lag))
passes=[]
for i in range(10):
 mask=signal.isna()&signal.shift(12).isna();n=int(mask.sum());passes.append(n)
 if not n:break
 signal.loc[mask]=0.0
assert signal.eq(0).all()and passes==[25,0]
checks.append({'artificial':'25observedmonths bothsignalNA simultaneousrule','reference_pass_counts':passes,'match':True})
(P/'numpy_reference_checks.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'numpy':np.__version__,'pandas':pd.__version__,'method':'artificial NumPyIEEE +literalNULL masks, pandas simultaneoussignalrule; notnativePolars','results':checks},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks)}))
