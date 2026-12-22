import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,math,time
from decimal import Decimal
from native import C,call
from oracle import series
H=Path(__file__).resolve().parent

def equal(v,q,name):
 if not math.isfinite(v):return (q.is_nan()and math.isnan(v))or(q.is_infinite()and math.isinf(v)and(v>0)==(q>0))
 if not q.is_finite():return False
 if name=='ht_trendmode':return Decimal(v)==q
 return abs(Decimal.from_float(v)-q)<=Decimal('1e-8'if name.startswith('ht_')else'1e-12')+Decimal('1e-9'if name.startswith('ht_')else'1e-10')*abs(q)
def compare(sid,x):
 c=C[sid];beg,a=call(sid,x);ob,b=series(c['name'],x,c['parameters'],c['lookback'],c['kind']);assert beg==ob==c['lookback'],(sid,beg,ob);assert len(a)==len(b),(sid,len(a),len(b));fails=[]
 for i,(v,q)in enumerate(zip(a,b),beg):
  for j,(vv,qq)in enumerate(zip(v,q)):
   if not equal(vv,qq,c['name']):fails.append({'ordinal':i,'output':c['outputs'][j],'native':str(vv),'oracle80':str(qq)})
 return {'begin':beg,'vectors':len(a),'scalar_count':sum(map(len,a)),'failed_scalars':len(fails),'failures':fails,'native_last':list(map(str,a[-1])),'oracle80_last':list(map(str,b[-1]))}
if __name__=='__main__':
 cases={'wave':[100+math.sin(i*.17)*5+math.cos(i*.047)*3+i*.013 for i in range(180)],'up':[float(i+1)for i in range(180)],'down':[float(200-i)for i in range(180)],'flat':[7.0]*180,'zero':[0.0]*180}
 out=[];errors=[]
 for sid in C:
  for name,x in cases.items():
   try:r=compare(sid,x);out.append({'source_id':sid,'fixture':name,**r});print(sid,name,r['failed_scalars'],flush=True)
   except Exception as e:errors.append({'source_id':sid,'fixture':name,'error':repr(e)});print('ERROR',sid,name,repr(e),flush=True)
 (H/'artificial_math_tests.json').write_text(json.dumps({'checks':out,'errors':errors,'real_rows':0,'tolerance_unchanged':True},indent=2)+'\n')
 print('DONE',len(out),'errors',len(errors),'failed',sum(r['failed_scalars']for r in out),flush=True)
