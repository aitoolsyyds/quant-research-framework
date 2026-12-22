"""Explicit translation-equivariant numerical preconditioning project versions.
Not applied to other functions or fields. Original data guards run first.
C source lane remains separate, never overwrite its results.
"""
import math
from native import C,call
NAMES={'supertrend','ac','ao','eri','gator','smi','sqzmom','emv','kvo'}
VERSIONS={n:n.upper()+'_CENTERED_SAME_FORMULA_v1'for n in NAMES}
def call_project(sid,cols):
 c=C[sid];name=c['name']
 if name not in NAMES:return None
 anchor=cols['close'][0]if 'close'in cols else (cols['high'][0]+cols['low'][0])/2
 centered={f:values[:]if f=='volume'else[math.fsum([x,-anchor])for x in values]for f,values in cols.items()}
 begin,raw=call(sid,centered)
 if name=='supertrend':raw=[[math.fsum([row[0],anchor]),row[1]]for row in raw]
 return begin,raw
