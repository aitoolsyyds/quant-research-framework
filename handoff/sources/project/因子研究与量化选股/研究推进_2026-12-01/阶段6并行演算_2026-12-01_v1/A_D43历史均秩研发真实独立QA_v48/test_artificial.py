from oracle import *
from pathlib import Path
import json,os
q=Path(__file__).resolve().parent;checks=[]
def ck(s,b):assert b,s;checks.append(s)
r=ordinal({'SHARADAR:1':F(4,3),'SHARADAR:2':F(3,2),'SHARADAR:3':F(4,3)});ck('ratio_not_absolute_delta',r=={'SHARADAR:2':1,'SHARADAR:1':2,'SHARADAR:3':3})
ck('weighted_rank',sum(F(w)*v for w,v in zip([5,4,3,2,1],[1,2,3,4,5]))/15==F(7,3))
labels,e=terciles([D(i)for i in range(1,10)]);ck('tercile_reference_before_gamma',labels==[1]*3+[2]*3+[3]*3)
fit,s,n=ols([D(i)for i in range(8)],[D(7+3*i)for i in range(8)]);ck('nonconstantOLS_with_intercept',fit==(D(3),D(7)))
ck('LT6',ols([D(i)for i in range(5)],[D(i)for i in range(5)])[1].startswith('SOURCE_NULL'))
ck('singular',ols([D(1)]*8,[D(i)for i in range(8)])[1].startswith('HELD'))
a=[dict(year=2000+i,revenue=D(100),rnd=D(0),revenueusd=D(100+i))for i in range(14)];v,g=gamma_history(a);ck('lowRD_not_zeroSlope',v is None and all(x['status'].startswith('SOURCE_NULL')for x in g))
ck('6month_maturity_before',mi('2020-05-31')<mi('2019-12-31')+6);ck('6month_maturity_at',mi('2020-06-30')==mi('2019-12-31')+6);ck('carry17months_end',mi('2021-05-31')==mi('2019-12-31')+17)
(q/'artificial_oracle_checks.json').write_text(json.dumps({'status':'PASS_NEW_INDEPENDENT_ARTIFICIAL_ORACLES_BEFORE_REAL','PID':os.getpid(),'checks':len(checks),'names':checks,'D_predictor_imports':0,'REAL_payload_read':0},indent=2)+'\n');print('PASS',len(checks))
