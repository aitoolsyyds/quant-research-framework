import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,math,time
from decimal import Decimal
from native import C,call
from oracle import series
H=Path(__file__).resolve().parent

def equal(v,q,typ):
 if typ=='int':return Decimal(v)==q
 if not math.isfinite(v):return(q.is_nan()and math.isnan(v))or(q.is_infinite()and math.isinf(v)and(v>0)==(q>0))
 return q.is_finite()and abs(Decimal.from_float(v)-q)<=Decimal('1e-12')+Decimal('1e-10')*abs(q)
def compare(sid,cols,precision=80):
 c=C[sid];b,a=call(sid,cols);bb,q=series(c['name'],cols,c['parameters'],c['lookback'],c['kind'],precision);assert b==bb==c['lookback'],(sid,b,bb);assert len(a)==len(q),(sid,len(a),len(q));fail=[]
 for i,(v,r)in enumerate(zip(a,q),b):
  for j,(vv,qq)in enumerate(zip(v,r)):
   if not equal(vv,qq,c['output_types'][j]):fail.append({'input_ordinal':i,'output':c['outputs'][j],'native':str(vv),'reference':str(qq),'integer':c['output_types'][j]=='int'})
 return {'begin':b,'vectors':len(a),'scalars':sum(map(len,a)),'failed_scalars':len(fail),'failures':fail,'native_last':list(map(str,a[-1])),'reference_last':list(map(str,q[-1]))}
def fixture(kind,N=180):
 base=[100+5*math.sin(i*.17)+i*.01 for i in range(N)]if kind=='wave'else[float(i+10)for i in range(N)]if kind=='up'else[float(200-i)for i in range(N)]if kind=='down'else[10.]*N
 return {'open':[z+.3*math.sin(i*.31)for i,z in enumerate(base)],'high':[z+1.5+.1*(i%3)for i,z in enumerate(base)],'low':[z-1.2-.1*(i%2)for i,z in enumerate(base)],'close':base,'volume':[1000.+float(i%13)*51 for i in range(N)]}
if __name__=='__main__':
 out=[];errs=[]
 for sid,c in C.items():
  for k in ['wave','up','down','flat']:
   cols={f:v for f,v in fixture(k).items()if f in c['fields']}
   try:r=compare(sid,cols);out.append({'source_id':sid,'fixture':k,**r});print(sid,k,r['failed_scalars'],flush=True)
   except Exception as e:errs.append({'source_id':sid,'fixture':k,'error':repr(e)});print('ERROR',sid,k,repr(e),flush=True)
 (H/'artificial_math_tests.json').write_text(json.dumps({'checks':out,'errors':errs,'precision':80,'real_rows':0,'tolerances_preregistered':True},indent=2)+'\n');print('DONE',len(out),'errors',len(errs),'mismatch',sum(r['failed_scalars']for r in out),flush=True)
