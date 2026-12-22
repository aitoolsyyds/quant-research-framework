"""Independent high precision formulas. No import of native code or producer kernel."""
from decimal import Decimal,localcontext
from fractions import Fraction
import math
D=lambda x:Decimal.from_float(x)if isinstance(x,float)else Decimal(x)
Z=Decimal(0);ONE=Decimal(1);HUNDRED=Decimal(100)
def div(a,b):
 if b:return a/b
 return Decimal('NaN')if not a else Decimal('Infinity')if a>0 else Decimal('-Infinity')
def answer(name,columns,p):
 with localcontext()as ctx:
  ctx.prec=80
  a={f:[D(v)for v in values]for f,values in columns.items()};n=int(p.get('optInTimePeriod',1));size=len(next(iter(a.values())));o=a.get('open');h=a.get('high');l=a.get('low');c=a.get('close');v=a.get('volume');mean=lambda x:sum(x,Z)/len(x);tail=lambda x:x[-n:];R=h[-1]-l[-1]if h is not None else None
  if name=='avgprice':return[(o[-1]+h[-1]+l[-1]+c[-1])/4]
  if name=='medprice':return[(h[-1]+l[-1])/2]
  if name=='typprice':return[(h[-1]+l[-1]+c[-1])/3]
  if name=='wclprice':return[(h[-1]+l[-1]+2*c[-1])/4]
  if name=='bop':return[div(c[-1]-o[-1],R)if R>0 else Z]
  if name=='ibs':return[div(c[-1]-l[-1],R)if R>0 else Decimal('.5')]
  if name=='marketfi':return[div(R,v[-1])if v[-1]!=0 else Z]
  if name=='midprice':return[(max(tail(h))+min(tail(l)))/2]
  if name=='adr':return[mean([hi-lo for hi,lo in zip(tail(h),tail(l))])]
  if name=='aroon'or name=='aroonosc':
   hh=h[-n-1:];ll=l[-n-1:];up=Decimal(max(i for i,x in enumerate(hh)if x==max(hh)))*100/n;down=Decimal(max(i for i,x in enumerate(ll)if x==min(ll)))*100/n
   return[down,up]if name=='aroon'else[up-down]
  if name=='donchian':
   hi=max(tail(h));lo=min(tail(l));return[hi,(hi+lo)/2,lo]
  if name=='willr':
   hi=max(tail(h));lo=min(tail(l));r=hi-lo
   return[(hi-c[-1])/(r/-100)if abs(r)>D(1e-14)*(abs(hi)+abs(lo))else Z]
  if name=='cci':
   typ=[(hi+lo+cl)/3 for hi,lo,cl in zip(tail(h),tail(l),tail(c))];mu=mean(typ);mad=mean([abs(x-mu)for x in typ]);delta=typ[-1]-mu;eps=D(1e-14)*abs(mu)
   return[delta/(D(.015)*mad)if abs(delta)>eps and abs(mad)>eps and D(.015)*mad!=0 else Z]
  if name in ['trange','chop','choptr','atr','natr']:
   tr=[max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1]))for i in range(1,size)]
   if name=='trange':return[tr[-1]]
   if name in ['chop','choptr']:
    box=max(tail(h))-min(tail(l))if name=='chop'else max(max(h[i],c[i-1])for i in range(size-n,size))-min(min(l[i],c[i-1])for i in range(size-n,size));total=sum(tr[-n:],Z)
    return[HUNDRED if box<=0 or total<=0 else HUNDRED*(total/box).ln()/D(n).ln()]
   avg=mean(tr[:n]);beta=D(n-1)/n;alpha=ONE-beta
   for x in tr[n:]:avg=alpha*x+beta*avg
   return[avg if name=='atr'or n==1 else div(avg,c[-1])*100 if c[-1]else Z]
  if name=='rogerssatchell':
   terms=[]
   for op,hi,lo,cl in zip(tail(o),tail(h),tail(l),tail(c)):
    terms.append((hi/cl).ln()*(hi/op).ln()+(lo/cl).ln()*(lo/op).ln()if min(op,hi,lo,cl)>0 else Z)
   var=mean(terms);return[D(p['optInAnnualization']).sqrt()*var.sqrt()if var>0 else Z]
  if name=='vwma':return[div(sum((cl*vol for cl,vol in zip(tail(c),tail(v))),Z),sum(tail(v),Z))if n>1 else c[-1]]
  if name=='cmf':
   flows=[((cl-lo)-(hi-cl))/(hi-lo)*vol if hi>lo else Z for hi,lo,cl,vol in zip(tail(h),tail(l),tail(c),tail(v))];total=sum(tail(v),Z);return[sum(flows,Z)/total if total>0 else Z]
  if name=='rvol':return[div(v[-1],mean(v[-n-1:-1]))]
  if name in ['ema','rma']:
   beta=D(n-1)/(n+1 if name=='ema'else n);alpha=ONE-beta;state=mean(c[:n])
   for x in c[n:]:state=alpha*x+beta*state
   return[state]
  if name=='obv':return[v[0]+sum((v[i]if c[i]>c[i-1]else -v[i]if c[i]<c[i-1]else Z for i in range(1,size)),Z)]
  if name=='ad':return[sum((((cl-lo)-(hi-cl))/(hi-lo)*vol if hi>lo else Z for hi,lo,cl,vol in zip(h,l,c,v)),Z)]
  if name=='vwap':
   total=sum(v,Z);return[sum((((hi+lo+cl)/3)*vol for hi,lo,cl,vol in zip(h,l,c,v)),Z)/total if total>0 else Z]
  if name in ['nvi','pvi']:
   state=D(1000)
   for i in range(1,size):
    cond=v[i]<v[i-1]if name=='nvi'else v[i]>v[i-1]
    if cond and c[i-1]!=0:state=state*c[i]/c[i-1]
   return[state]
  if name=='pvt':return[sum(((c[i]-c[i-1])/c[i-1]*v[i]if c[i-1]!=0 else Z for i in range(1,size)),Z)]
  if name=='wad':return[sum((c[i]-min(l[i],c[i-1])if c[i]>c[i-1]else c[i]-max(h[i],c[i-1])if c[i]<c[i-1]else Z for i in range(1,size)),Z)]
  if name.startswith('cdl'):
   body=abs(c[-1]-o[-1]);upper=h[-1]-max(c[-1],o[-1]);lower=min(c[-1],o[-1])-l[-1];color=1 if c[-1]>=o[-1]else -1
   if name=='cdlengulfing':
    prevcolor=1 if c[-2]>=o[-2]else -1;bull=color==1 and prevcolor==-1 and((c[-1]>=o[-2]and o[-1]<c[-2])or(c[-1]>o[-2]and o[-1]<=c[-2]));bear=color==-1 and prevcolor==1 and((o[-1]>=c[-2]and c[-1]<o[-2])or(o[-1]>c[-2]and c[-1]<=o[-2]));return[D(color*(100 if o[-1]!=c[-2]and c[-1]!=o[-2]else 80)if bull or bear else 0)]
   bmean=mean([abs(cl-op)for cl,op in zip(c[-11:-1],o[-11:-1])]);thr=D(.1)*mean([hi-lo for hi,lo in zip(h[-11:-1],l[-11:-1])]);doji=body<=thr
   cond={'cdldoji':doji,'cdlmarubozu':body>bmean and upper<thr and lower<thr,'cdlspinningtop':upper>body and lower>body and body<bmean,'cdlhighwave':body<bmean and upper>2*body and lower>2*body,'cdllongleggeddoji':doji and(lower>body or upper>body),'cdldragonflydoji':doji and upper<thr and lower>thr,'cdlgravestonedoji':doji and lower<thr and upper>thr}[name];return[D((color if name in ['cdlmarubozu','cdlspinningtop','cdlhighwave']else 1)*100 if cond else 0)]
  if name=='sma':return[mean(tail(c))]
  if name.startswith('linearreg')or name=='tsf':
   y=tail(c);xb=D(n-1)/2;mu=mean(y);slope=sum(((D(i)-xb)*(z-mu)for i,z in enumerate(y)),Z)/sum(((D(i)-xb)**2 for i in range(n)),Z);intercept=mu-slope*xb
   if name=='linearreg_slope':return[slope]
   if name=='linearreg_intercept':return[intercept]
   if name=='linearreg_angle':return[D(math.atan(float(slope))*180/math.pi)]
   return[intercept+slope*(n if name=='tsf'else n-1)]
  raise ValueError(name)
