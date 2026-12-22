"""B handwritten eight formulas. No C production/oracle imports."""
from fractions import Fraction as F
from decimal import Decimal,localcontext
import math
IDS=('001','008','014','019','029','034','035','052')
def full(x):return all(v is not None for v in x)
def tsum(x):return sum(x)if full(x)else None
def variance(x):
 n=len(x);return (n*sum(v*v for v in x)-sum(x)**2)/(n*(n-1))if full(x)else None
def rank(x):
 out={p:None for p in x};pairs=sorted((v,p)for p,v in x.items()if v is not None);n=len(pairs);i=0
 while i<n:
  j=i+1
  while j<n and pairs[j][0]==pairs[i][0]:j+=1
  for _,p in pairs[i:j]:out[p]=F(i+j+1,2*n)
  i=j
 return out
def tsrank(x):
 if not full(x):return None
 q=x[-1];return F(2*sum(v<q for v in x)+sum(v==q for v in x)+1,2*len(x))
def pearson(x,y):
 if not full(x+y):return None
 n=len(x);sx=sum(x);sy=sum(y);xx=n*sum(v*v for v in x)-sx*sx;yy=n*sum(v*v for v in y)-sy*sy
 if xx==0 or yy==0:return None
 xy=n*sum(a*b for a,b in zip(x,y))-sx*sy
 with localcontext()as ctx:
  ctx.prec=100;D=lambda f:Decimal(f.numerator)/Decimal(f.denominator)
  return float(D(xy)/(D(xx)*D(yy)).sqrt())
def scalar(v,field):return F.from_float(float(v))if math.isfinite(float(v))and(v>=0 if field=='volume'else v>0)else None
def build_features(mats,pids):
 out={};date_count=mats['close'].shape[1];t=date_count-1
 for i,p in enumerate(pids):
  c=[scalar(v,'close')for v in mats['close'][i]];r=[None]+[None if a is None or b is None else(b-a)/a for a,b in zip(c,c[1:])]
  take=lambda field,n,end=t:[scalar(v,field)for v in mats[field][i,end-n+1:end+1]]
  power=[]
  for k in range(t-4,t+1):
   if r[k]is None:power.append(None)
   elif r[k]<0:power.append(variance(r[k-19:k+1]))
   else:power.append(c[k]*c[k])
  arg=None if not full(power)else F(next(j+1 for j,v in enumerate(power)if v==max(power)))
  o_now=tsum(take('open',5));r_now=tsum(r[-5:]);o_lag=tsum(take('open',5,t-10));r_lag=tsum(r[t-14:t-9])
  delta8=None if not full([o_now,r_now,o_lag,r_lag])else o_now*r_now-o_lag*r_lag
  dr=None if r[t]is None or r[t-3]is None else r[t]-r[t-3]
  rho=pearson(take('open',10),take('volume',10))
  s250=tsum(r[-250:]);q19=None if s250 is None else 1+s250
  sign19=None if c[t]is None or c[t-7]is None else F(((c[t]-c[t-7])*2>0)-((c[t]-c[t-7])*2<0))
  v2=variance(r[-2:]);v5=variance(r[-5:]);ratio34=None if v2 is None or v5 is None or v5==0 else v2/v5
  dc=None if c[t]is None or c[t-1]is None else c[t]-c[t-1]
  v35=tsrank(take('volume',32));pr=[]
  for k in range(t-15,t+1):
   h=scalar(mats['high'][i,k],'high');l=scalar(mats['low'][i,k],'low');pr.append(None if not full([c[k],h,l])else c[k]+h-l)
  b35=tsrank(pr);r35=tsrank(r[-32:]);q35=None if not full([v35,b35,r35])else v35*(1-b35)*(1-r35)
  a=tsum(r[-240:]);b=tsum(r[-20:]);q52=None if a is None or b is None else(a-b)/220
  ls=take('low',5);ll=take('low',5,t-5);low52=None if not full(ls+ll)else-min(ls)+min(ll);vol52=tsrank(take('volume',5))
  tr29=tsrank([None if q is None else-q for q in r[t-10:t-5]])
  out[p]=dict(arg001=arg,delta008=delta8,delta_r014=dr,corr014=rho,sum019=q19,sign019=sign19,ratio034=ratio34,delta034=dc,value035=q35,sum052=q52,low052=low52,vol052=vol52,tr029=tr29)
 return out
def literal029(mats,pids,pools,endpoint):
 ix={p:i for i,p in enumerate(pids)};inner={};nodes=[]
 for t in range(endpoint-5,endpoint+1):
  delta={}
  for p in pools[t]:
   a=scalar(mats['close'][ix[p],t],'close');b=scalar(mats['close'][ix[p],t-5],'close');delta[p]=None if a is None or b is None else(a-1)-(b-1)
  a=rank(delta);b=rank({p:None if v is None else-v for p,v in a.items()});inner[t]=rank(b)
  nodes.append(dict(t=t,full=len(delta),valid_delta=sum(v is not None for v in delta.values()),valid_inner=sum(v is not None for v in inner[t].values())))
 outer={};logzero=[]
 with localcontext()as ctx:
  ctx.prec=200
  for t in range(endpoint-4,endpoint+1):
   mins={}
   for p in pools[t]:
    a=inner[t].get(p);b=inner[t-1].get(p);mins[p]=None if a is None or b is None else min(a,b)
   logs={p:None if v is None or v<=0 else(Decimal(v.numerator)/Decimal(v.denominator)).ln()for p,v in mins.items()}
   norm=sum(abs(v)for v in logs.values()if v is not None)
   scale={p:None if v is None or norm==0 else v/norm for p,v in logs.items()}
   # Literal scale/log and two ranks, then product1.
   outer[t]=rank(rank(scale));logzero.append(dict(t=t,full=len(mins),valid=sum(v is not None for v in outer[t].values()),L1_zero=norm==0))
 return {p:None if not full([outer[t].get(p)for t in range(endpoint-4,endpoint+1)])else min(outer[t][p]for t in range(endpoint-4,endpoint+1))for p in pools[endpoint]},dict(inner=nodes,outer=logzero)
def compute(mats,pids,pools):
 t=mats['close'].shape[1]-1;features=build_features(mats,pids);pool=pools[t]
 rs={key:rank({p:features[p][key]for p in pool})for key in ['arg001','delta008','delta_r014','sum019','ratio034','delta034','sum052']}
 combined34={p:None if rs['ratio034'][p]is None or rs['delta034'][p]is None else(1-rs['ratio034'][p])+(1-rs['delta034'][p])for p in pool};r34=rank(combined34)
 a29,trace=literal029(mats,pids,pools,t);result={s:{}for s in IDS}
 for p in pool:
  f=features[p]
  result['001'][p]=None if rs['arg001'][p]is None else rs['arg001'][p]-F(1,2)
  result['008'][p]=None if rs['delta008'][p]is None else-rs['delta008'][p]
  result['014'][p]=None if not full([rs['delta_r014'][p],f['corr014']])else-float(rs['delta_r014'][p])*f['corr014']
  result['019'][p]=None if not full([rs['sum019'][p],f['sign019']])else-f['sign019']*(1+rs['sum019'][p])
  result['029'][p]=None if not full([a29[p],f['tr029']])else a29[p]+f['tr029']
  result['034'][p]=r34[p];result['035'][p]=f['value035']
  result['052'][p]=None if not full([f['low052'],rs['sum052'][p],f['vol052']])else f['low052']*rs['sum052'][p]*f['vol052']
 return result,trace

