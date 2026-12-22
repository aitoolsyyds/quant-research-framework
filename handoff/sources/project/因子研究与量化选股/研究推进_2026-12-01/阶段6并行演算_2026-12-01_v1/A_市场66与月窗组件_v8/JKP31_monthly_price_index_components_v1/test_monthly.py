import sys
sys.dont_write_bytecode=True
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal as D
from copy import deepcopy
import json,math
from monthly import calculate,independent_answer
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())
def equal(a,b):
    if a is None or b is None:return a is b
    d=D(b.numerator)/D(b.denominator)
    return abs(D.from_float(a)-d)<=D('1e-12')+D('1e-10')*abs(d)
# Deterministic endpoint series. First return deliberately unknown, not filled0.
rows=[]
for i in range(300):
    p=10.+i*.25
    rows.append({'month':f'{2000+i//12:04d}-{i%12+1:02d}','price':p,'ret':p/rows[-1]['price']-1 if rows else None})
checks=[]
for r in C['source_scope']:
    sp=r['parameters'];a=calculate(rows,sp);q=independent_answer(rows,sp);assert a['status']=='VALID' and equal(a['raw'],q),(r['source_id'],a,str(q))
    short=rows[:sp['minimum_count']-1];s=calculate(short,sp);assert s['status']=='INSUFFICIENT_MONTH_COUNT'
    checks.append({'source_id':r['source_id'],'all_valid_raw':a['raw'],'oracle_exact':str(q),'short_count_rejected':True})
# Terminal source ret_x guard remains even when ratio endpoints exist.
spec={'kind':'RET_RI_RATIO','i':1,'j':6,'minimum_count':7};x=deepcopy(rows);x[-2]['ret']=None
assert calculate(x,spec)['status']=='MISSING_REQUIRED_MONTHLY_RETURN'
# Earlier out-of-window missing is not mechanically a full-prefix failure.
x=deepcopy(rows);x[2]['ret']=None
assert calculate(x,spec)['status']=='VALID'
# Annual formula need not inherit unrelated nonannual missing; na does.
specs={r['source_id']:r['parameters']for r in C['source_scope']}
x=deepcopy(rows);x[-1]['ret']=None
assert calculate(x,specs['JKP153:seas_1_1an'])['status']=='VALID'
assert calculate(x,specs['JKP153:seas_1_1na'])['status']=='MISSING_REQUIRED_MONTHLY_RETURN'
# Source count boundary may pass yet earliest selected return remains left-censored.
assert calculate(rows[:12],specs['JKP153:seas_1_1an'])['status']=='MISSING_REQUIRED_MONTHLY_RETURN'
report={'status':'PASS_31_WINDOWS_AND_5_MISSING_BOUNDARIES','ID_checks':checks,'IDs':31,'boundary_checks':5,'unknown_not_zero':True,'original_source_body_reads':0,'controller_signoff':None}
(H/'artificial_tests.json').write_text(json.dumps(report,indent=2)+'\n');print('PASS31windows+5boundaries',flush=True)
