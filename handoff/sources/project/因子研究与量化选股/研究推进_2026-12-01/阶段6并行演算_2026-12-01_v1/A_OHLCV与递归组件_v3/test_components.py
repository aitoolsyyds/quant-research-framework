from pathlib import Path
from decimal import Decimal
import json,math,random
from native import call,C
from math_oracle import answer
from stable_project import compute,source_sma_running,source_recurrence
H=Path(__file__).resolve().parent;checks=[];stress=[]
def clean(x):
 if isinstance(x,float)and not math.isfinite(x):return str(x)
 if isinstance(x,Decimal):return str(x)
 if isinstance(x,dict):return{k:clean(v)for k,v in x.items()}
 if isinstance(x,list):return[clean(v)for v in x]
 return x
def agree(x,d,n):
 if not d.is_finite():return math.isnan(x)if d.is_nan()else math.isinf(x)and (x>0)==(d>0)
 if not math.isfinite(x):return False
 lim=(Decimal('1e-10')+Decimal('1e-9')*abs(d))if n.startswith('linearreg')or n=='tsf'else Decimal('1e-12')+Decimal('1e-10')*abs(d)
 return abs(Decimal.from_float(float(x))-d)<=lim
for sid,cfg in C.items():
 name=cfg['name'];p=cfg['parameters'];n=max(40,cfg['container_bars']+12);rng=random.Random(37);cases={}
 for case in ['varied','flat','ties','tiny_scale','zero_volume']:
  cls=[20.+((i*7)%19)/5+rng.random()*.05 for i in range(n)];op=[x+(.25 if i%2 else -.25)for i,x in enumerate(cls)];hi=[max(x,y)+1.5 for x,y in zip(cls,op)];lo=[min(x,y)-1. for x,y in zip(cls,op)];vol=[100.+(i*17)%53 for i in range(n)]
  if case=='flat':cls=[20.]*n;op=cls[:];hi=cls[:];lo=cls[:]
  if case=='ties':cls=[20.+(i%3)for i in range(n)];op=[20.]*n;hi=[23.]*n;lo=[19.]*n
  if case=='tiny_scale':cls=[x*1e-18 for x in cls];op=[x*1e-18 for x in op];hi=[x*1e-18 for x in hi];lo=[x*1e-18 for x in lo]
  if case=='zero_volume':vol=[0.]*n
  cases[case]={'close':cls,'open':op,'high':hi,'low':lo,'volume':vol}
 for label,cols in cases.items():
  b,out=call(sid,cols);assert b==cfg['source_lookback'],(sid,b,cfg['source_lookback']);assert all(len(a)==n-b for a in out.values());values=[a[-1]for a in out.values()];exact=answer(name,cols,p);ok=all(agree(v,d,name)for v,d in zip(values,exact));checks.append({'source_id':sid,'case':label,'native':values,'Decimal80':exact,'math_pass':ok});assert ok,(sid,label,values,list(map(str,exact)))
  # Verify every native sliding position against independently recomputed formula.
  for idx in range(b,n):
   d=answer(name,{k:v[:idx+1]for k,v in cols.items()},p);vals=[a[idx-b]for a in out.values()];assert all(agree(v,x,name)for v,x in zip(vals,d)),(sid,label,idx,vals,list(map(str,d)))
  checks.append({'source_id':sid,'case':label+'_all_sliding_math','outputs':n-b,'pass':True})
  if cfg['category']=='STRICT_PREFIX_STATE':
   ref=source_recurrence(name,cols,p);ys=next(iter(out.values()));assert len(ref)==len(ys);assert all(x==y or(math.isnan(x)and math.isnan(y))for x,y in zip(ref,ys)),(sid,label,'sourceorder');checks.append({'source_id':sid,'case':label+'_binary64_order','count':len(ys),'pass':True})
  if cfg['category']=='STABLE_MATH_PROJECT':
   stable=compute(name,cols,p);assert all(agree(v,d,name)for v,d in zip(stable,exact));checks.append({'source_id':sid,'case':label+'_stable_project','pass':True})
 if cfg['category']=='STABLE_MATH_PROJECT':
  seq=[1e16]+[1.]*60 if name=='sma'else[1e16+(i%7)*2 for i in range(45)];cols={'close':seq};b,o=call(sid,cols);d=answer(name,cols,p);stable=compute(name,cols,p);assert all(agree(v,x,name)for v,x in zip(stable,d)),(sid,'stablehighoffset');native=list(o.values())[0][-1];stress.append({'source_id':sid,'case':'knowncancellation_or_highoffset','native':native,'stable_project':stable,'Decimal80':d,'native_math_pass':agree(native,d[0],name),'stable_math_pass':True})
  if name=='sma':assert list(o.values())[0]==source_sma_running(seq,int(p['optInTimePeriod']));checks.append({'source_id':sid,'case':'sourceSMA_double_running_order_exact','pass':True})
# Positive/nonpositive candle classification and equality80 manually constructed, independent branchmath.
for sid in [s for s in C if s.startswith('TALIB::CDL')]:
 cfg=C[sid];n=max(12,cfg['container_bars']);name=cfg['name'];columns={'open':[10.]*n,'close':[11.]*n,'high':[12.]*n,'low':[9.]*n}
 targets={'cdldoji':(10.,11.,9.,10.),'cdlmarubozu':(10.,13.,10.,13.),'cdlspinningtop':(10.,11.,9.,10.25),'cdlhighwave':(10.,12.,8.,10.25),'cdllongleggeddoji':(10.,12.,8.,10.),'cdldragonflydoji':(10.,10.,8.,10.),'cdlgravestonedoji':(10.,12.,10.,10.),'cdlengulfing':(9.,12.,8.,12.)}
 if name=='cdlengulfing':columns['open'][-2]=11.;columns['close'][-2]=10.
 for f,x in zip(['open','high','low','close'],targets[name]):columns[f][-1]=x
 _,out=call(sid,columns);a=next(iter(out.values()))[-1];d=answer(name,columns,cfg['parameters'])[0];assert a==int(d)and a!=0,(sid,a,d);checks.append({'source_id':sid,'case':'manually_constructed_positive','raw':a,'oracle':str(d),'pass':True})
 if name=='cdlengulfing':
  columns['open'][-1]=10.;_,out=call(sid,columns);assert next(iter(out.values()))[-1]==80;checks.append({'source_id':sid,'case':'edgeequality_magnitude80','pass':True})
report={'status':'PASS_ARTIFICIAL_SOURCE_AND_MATH_WITH_SOURCE_LIMITS_RETAINED','checks':checks,'count':len(checks),'stress_diagnostics':stress,'real_packet_reads':0,'source_body_reads':0,'not_all_source_parameters_or_domains':True};(H/'test_results.json').write_text(json.dumps(clean(report),ensure_ascii=False,indent=2,allow_nan=False)+'\n');print(json.dumps({'status':report['status'],'count':len(checks),'native_stress_failed':[r['source_id']for r in stress if not r['native_math_pass']]}))
