"""Independent direct-window / Decimal reference. No source library imported.
Every reference output uses source registered warm-up/seed; math precision is explicit.
"""
from decimal import Decimal,localcontext
from pathlib import Path
import importlib.util,sys
sys.dont_write_bytecode=True
D=lambda x:Decimal.from_float(x)if isinstance(x,float)else Decimal(x)
Z=Decimal(0);ONE=Decimal(1);EPS=D(1e-14)
def mean(v):return sum(v,Z)/len(v)
def zero(v,scale):return abs(v)<=EPS*scale
def ema(v,n,alpha=None):
 if len(v)<n:return []
 z=mean(v[:n]);a=D(2)/(n+1)if alpha is None else alpha;out=[z]
 for x in v[n:]:z+=a*(x-z);out.append(z)
 return out
def sma(v,n):return[mean(v[i-n+1:i+1])for i in range(n-1,len(v))]
def smooth_at(v,n,begin,alpha=None):return dict(enumerate(ema(v[begin-n+1:],n,alpha),begin))
def TR(h,l,c):return[Z]+[max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1]))for i in range(1,len(c))]
def ATR(h,l,c,n,begin=None):
 if begin is None:begin=n
 tr=TR(h,l,c);return smooth_at(tr,n,begin,ONE/n)
def rows(b,vals):return b,vals

def finite(name,a,p):
 h=a.get('high');l=a.get('low');c=a.get('close');o=a.get('open');v=a.get('volume');N=len(next(iter(a.values())));n=int(p.get('optInTimePeriod',1));t=N-1
 if name=='ichimoku':
  mids=[(max(h[-p[k]:])+min(l[-p[k]:]))/2 for k in ['optInTenkanPeriod','optInKijunPeriod','optInSenkouBPeriod']];return[mids[0],mids[1],(mids[0]+mids[1])/2,mids[2]]
 if name=='accbands':
  up=[];dn=[]
  for hi,lo in zip(h[-n:],l[-n:]):
   den=hi+lo;z=4*(hi-lo)/den if not zero(den,abs(hi)+abs(lo))else Z;up.append(hi*(1+z));dn.append(lo*(1-z))
  return[mean(up),mean(c[-n:]),mean(dn)]
 if name in ['ao','ac']:
  mid=[(hi+lo)/2 for hi,lo in zip(h,l)];f=p['optInFastPeriod'];s=p['optInSlowPeriod'];sig=p.get('optInSignalPeriod',1);av=[mean(mid[j-f+1:j+1])-mean(mid[j-s+1:j+1])for j in range(N-sig,N)];return[av[-1]if name=='ao'else av[-1]-mean(av)]
 if name=='fractal':
  j=N-1-p['optInRightBars'];start=N-1-p['optInLeftBars']-p['optInRightBars'];return[D(100*int(h[j]>max(h[start:j]+h[j+1:]))),D(100*int(l[j]<min(l[start:j]+l[j+1:])))]
 if name=='imi':
  ds=[b-a for a,b in zip(o[-n:],c[-n:])];up=sum((max(x,Z)for x in ds),Z);dn=sum((max(-x,Z)for x in ds),Z);return[100*up/(up+dn)if up+dn else D(50)]
 if name=='qstick':return[mean([cl-op for cl,op in zip(c[-n:],o[-n:])])]
 if name=='si':return[swing(a,t,p['optInLimitMove'])]
 if name=='mfi':
  tp=[(hi+lo+cl)/3 for hi,lo,cl in zip(h,l,c)];up=dn=Z
  for i in range(N-n,N):
   delta=tp[i]-tp[i-1];money=tp[i]*v[i]
   if zero(delta,abs(tp[i])+abs(tp[i-1])):continue
   if delta>0:up+=money
   else:dn+=money
  return[max(Z,min(D(100),100*max(up,Z)/(up+dn)))if up+dn>0 else Z]
 if name in ['stoch','stochf']:
  k=p['optInFastK_Period'];d=p['optInFastD_Period']if name=='stochf'else p['optInSlowD_Period'];ks=[]
  for i in range(k-1,N):
   hi=max(h[i-k+1:i+1]);lo=min(l[i-k+1:i+1]);ks.append(100*(c[i]-lo)/(hi-lo)if not zero(hi-lo,abs(hi)+abs(lo))else Z)
  if name=='stoch':ks=sma(ks,p['optInSlowK_Period'])
  return[ks[-1],mean(ks[-d:])]
 if name=='emv':
  ds=[]
  for i in range(N-n,N):
   rg=h[i]-l[i];vol=v[i]/D(p['optInVolumeDivisor']);ds.append((((h[i]+l[i])-(h[i-1]+l[i-1]))/2)*rg/vol if rg and vol else Z)
  return[mean(ds)]
 if name=='vortex':
  tr=TR(h,l,c);den=sum(tr[-n:],Z);return[sum((abs(h[i]-l[i-1])for i in range(N-n,N)),Z)/den if den>0 else Z,sum((abs(l[i]-h[i-1])for i in range(N-n,N)),Z)/den if den>0 else Z]
 if name=='ultosc':
  tr=TR(h,l,c);bp=[Z]+[c[i]-min(l[i],c[i-1])for i in range(1,N)];ps=sorted([p['optInTimePeriod1'],p['optInTimePeriod2'],p['optInTimePeriod3']]);s=Z
  for w,k in zip([4,2,1],ps):
   den=sum(tr[-k:],Z)
   if den>0:s+=w*sum(bp[-k:],Z)/den
  return[100*s/7]
 if name=='sqzmom':
  b=p['optInBBPeriod'];k=p['optInKCPeriod'];devs=[]
  for i in range(N-k,N):
   mid=(max(h[i-k+1:i+1])+min(l[i-k+1:i+1]))/2;devs.append(c[i]-(mid+mean(c[i-k+1:i+1]))/2)
  xb=D(k-1)/2;mu=mean(devs);slope=sum(((D(i)-xb)*(z-mu)for i,z in enumerate(devs)),Z)/sum(((D(i)-xb)**2 for i in range(k)),Z);momentum=mu+slope*xb
  mid=mean(c[-b:]);sd=mean([(z-mid)**2 for z in c[-b:]]).sqrt();up=mid+sd*D(p['optInNbDev']);lo=mid-sd*D(p['optInNbDev']);centre=mean(c[-k:]);band=mean(TR(h,l,c)[-k:]);sq=0
  for flag,key in [(3,'optInFactorNarrow'),(2,'optInFactorNormal'),(1,'optInFactorWide')]:
   factor=D(p[key])
   if lo>centre-factor*band and up<centre+factor*band:sq=flag;break
  if sq==0 and lo<centre-D(p['optInFactorWide'])*band and up>centre+D(p['optInFactorWide'])*band:sq=-1
  return[momentum,D(sq)]
 raise ValueError(name)
def swing(a,t,limit):
 o,h,l,c=(a[f]for f in ['open','high','low','close']);body=c[t]-o[t];prev=c[t-1]-o[t-1];up=abs(h[t]-c[t-1]);dn=abs(l[t]-c[t-1]);rg=abs(h[t]-l[t]);r=max(up-dn/2,dn-up/2,rg)+abs(prev)/4;n=c[t]-c[t-1]+body/2+prev/4
 return D(50)*(n/r)*(max(up,dn)/D(limit))if r else Z

def directional(name,h,l,c,n):
 N=len(h);plus=[Z];minus=[Z]
 for i in range(1,N):
  dp=h[i]-h[i-1];dm=l[i-1]-l[i];plus.append(dp if dp>0 and dp>dm else Z);minus.append(dm if dm>0 and dm>dp else Z)
 def summed(v):
  z=sum(v[1:n],Z);q={n-1:z}
  for i in range(n,N):z=z*(n-1)/n+v[i];q[i]=z
  return q
 pp=summed(plus);mm=summed(minus)
 if name in ['plus_dm','minus_dm']:return n-1,[[v]for v in (pp if name=='plus_dm'else mm).values()]
 tr=summed(TR(h,l,c));diP={i:100*pp[i]/tr[i]if tr[i]>0 else Z for i in range(n,N)};diM={i:100*mm[i]/tr[i]if tr[i]>0 else Z for i in range(n,N)}
 if name in ['plus_di','minus_di']:return n,[[v]for v in (diP if name=='plus_di'else diM).values()]
 dx={};last=Z
 for i in range(n,N):
  den=diP[i]+diM[i]
  if tr[i]>0 and abs(den)>=EPS:last=100*abs(diP[i]-diM[i])/den
  dx[i]=last
 if name=='dx':return n,[[v]for v in dx.values()]
 beg=2*n-1;z=sum((dx[i]for i in range(n,2*n)),Z)/n;adx={beg:z}
 for i in range(beg+1,N):
  if tr[i]>0 and abs(diP[i]+diM[i])>=EPS:z=z+(dx[i]-z)/n
  adx[i]=z
 if name=='adx':return beg,[[v]for v in adx.values()]
 b=beg+n-1;return b,[[(adx[i]+adx[i-n+1])/2]for i in range(b,N)]

def recursive(name,a,p,L):
 h=a.get('high');l=a.get('low');c=a.get('close');o=a.get('open');v=a.get('volume');N=len(next(iter(a.values())));n=int(p.get('optInTimePeriod',1));mid=[(hi+lo)/2 for hi,lo in zip(h,l)]if h is not None else None;out=[]
 if name in ['plus_dm','minus_dm','plus_di','minus_di','adx','adxr','dx']:return directional(name,h,l,c,n)
 if name in ['alligator','gator']:
  periods=[p['optInJawPeriod'],p['optInTeethPeriod'],p['optInLipsPeriod']];shifts=[p['optInJawShift'],p['optInTeethShift'],p['optInLipsShift']]
  if name=='alligator':
   legs=[smooth_at(mid,nn,L,ONE/nn)for nn in periods];return L,[[leg[t]for leg in legs]for t in range(L,N)]
  j,t,li=shifts;backs=[max(j-t,0),max(t-j,0),max(t-li,0),max(li-t,0)];ns=[periods[0],periods[1],periods[1],periods[2]];legs=[smooth_at(mid,nn,L-bk,ONE/nn)for nn,bk in zip(ns,backs)];return L,[[abs(legs[0][t-backs[0]]-legs[1][t-backs[1]]),-abs(legs[2][t-backs[2]]-legs[3][t-backs[3]])]for t in range(L,N)]
 if name=='eri':
  es=ema(c,n);return L,[[h[t]-es[t-L],l[t]-es[t-L]]for t in range(L,N)]
 if name in ['ce','cksp','kc','supertrend']:
  if name=='kc':
   tp=[(hi+lo+cl)/3 for hi,lo,cl in zip(h,l,c)];es=smooth_at(tp,n,L);atr=ATR(h,l,c,p['optInATRPeriod'],L);mul=D(p['optInNbDev']);return L,[[es[t]+mul*atr[t],es[t],es[t]-mul*atr[t]]for t in range(L,N)]
  atr=ATR(h,l,c,n);mul=D(p['optInMultiplier'])
  if name in ['ce','cksp']:
   longs={t:max(h[t-n+1:t+1])-mul*atr[t]for t in range(n,N)};shorts={t:min(l[t-n+1:t+1])+mul*atr[t]for t in range(n,N)}
   if name=='ce':return L,[[longs[t],shorts[t]]for t in range(L,N)]
   q=p['optInStopPeriod'];return L,[[max(longs[j]for j in range(t-q+1,t+1)),min(shorts[j]for j in range(t-q+1,t+1))]for t in range(L,N)]
  upper=mid[L]+mul*atr[L];lower=mid[L]-mul*atr[L];up=True;out=[[lower,D(1)]]
  for t in range(L+1,N):
   bu=mid[t]+mul*atr[t];bl=mid[t]-mul*atr[t]
   if bu<upper or c[t-1]>upper:upper=bu
   if bl>lower or c[t-1]<lower:lower=bl
   if up:
    if c[t]<lower:up=False
   elif c[t]>upper:up=True
   out.append([lower if up else upper,D(1 if up else-1)])
  return L,out
 if name in ['sar','sarext']:return SAR(name,h,l,p)
 if name=='ha':
  ho=(o[0]+c[0])/2;hc=(o[0]+h[0]+l[0]+c[0])/4;out=[[ho,max(h[0],ho,hc),min(l[0],ho,hc),hc]]
  for t in range(1,N):ho=(ho+hc)/2;hc=(o[t]+h[t]+l[t]+c[t])/4;out.append([ho,max(h[t],ho,hc),min(l[t],ho,hc),hc])
  return L,out
 if name=='asi':
  z=Z;out=[[z]]
  for t in range(1,N):z+=swing(a,t,p['optInLimitMove']);out.append([z])
  return 0,out
 if name=='zigzag':
  trend=-1;pivot=l[0];idx=0;out=[];up=D(float(1+p['optInSensitivity']/100));dn=D(float(1-p['optInSensitivity']/100));gate=p['optInMinTrendLength']
  for t in range(1,N):
   if trend==-1:
    if h[t]>=pivot*up and t-idx>=gate:trend=1;pivot=h[t];idx=t
    elif l[t]<=pivot:pivot=l[t];idx=t
   else:
    if l[t]<=pivot*dn and t-idx>=gate:trend=-1;pivot=l[t];idx=t
    elif h[t]>=pivot:pivot=h[t];idx=t
   if t>=L:out.append([pivot,D(trend),D(idx)])
  return L,out
 if name=='frama':
  z=mid[n-1];half=n//2;scale=D(float(-4.6/0.6931471805599453))
  for t in range(n,N):
   hi1=max(h[t-half+1:t+1]);lo1=min(l[t-half+1:t+1]);hi2=max(h[t-n+1:t-half+1]);lo2=min(l[t-n+1:t-half+1]);r1=hi1-lo1;r2=hi2-lo2;rg=max(hi1,hi2)-min(lo1,lo2)
   if r1>0 and r2>0 and r1+r2>rg:alpha=(scale*((r1+r2)/rg).ln()).exp();z=alpha*mid[t]+(1-alpha)*z
   else:z=mid[t]
   out.append([z])
  return L,out
 if name=='fisher':
  s=z=Z
  for t in range(L,N):
   hi=max(mid[t-n+1:t+1]);lo=min(mid[t-n+1:t+1]);rat=(mid[t]-lo)/(hi-lo)if not zero(hi-lo,abs(hi)+abs(lo))else D(.5);s=D(.33)*2*(rat-D(.5))+D(.67)*s
   if s>D(.99):s=D(.999)
   if s<D(-.99):s=D(-.999)
   f=D(.5)*((1+s)/(1-s)).ln()+D(.5)*z;out.append([f,z]);z=f
  return L,out
 if name in ['kdj','pso','smi']:
  k=p.get('optInFastK_Period',n);ks=[];nums=[];dens=[]
  for t in range(k-1,N):
   hi=max(h[t-k+1:t+1]);lo=min(l[t-k+1:t+1]);ks.append(100*(c[t]-lo)/(hi-lo)if not zero(hi-lo,abs(hi)+abs(lo))else D(50 if name=='pso'else 0));nums.append(c[t]-(hi+lo)/2);dens.append(hi-lo)
  if name=='kdj':
   sk=p['optInSlowK_Period'];sd=p['optInSlowD_Period'];skv=ema(ks,sk,ONE/sk);sdv=ema(skv,sd,ONE/sd);return L,[[skv[i+sd-1],d,3*skv[i+sd-1]-2*d]for i,d in enumerate(sdv)]
  if name=='pso':
   nn=p['optInEMAPeriod'];e=ema(ema([D(.1)*(z-50)for z in ks],nn),nn);return L,[[(z.exp()-1)/(z.exp()+1)]for z in e]
  slow=p['optInSlowPeriod'];fast=p['optInFastPeriod'];sig=p['optInSignalPeriod'];num=ema(ema(nums,slow),fast);den=ema(ema(dens,slow),fast);sm=[200*x/y if y>0 else Z for x,y in zip(num,den)];ss=ema(sm,sig);return L,[[sm[i+sig-1],s]for i,s in enumerate(ss)]
 if name=='efi':return L,[[z]for z in ema([(c[t]-c[t-1])*v[t]for t in range(1,N)],n)]
 if name in ['pvo','cvi','massi']:
  if name=='pvo':
   f=p['optInFastPeriod'];s=p['optInSlowPeriod'];ef=dict(enumerate(ema(v,f),f-1));es=dict(enumerate(ema(v,s),s-1));return L,[[100*(ef[t]-es[t])/es[t]if abs(es[t])>=EPS else Z]for t in range(L,N)]
  rg=[hi-lo for hi,lo in zip(h,l)]
  if name=='cvi':
   e=ema(rg,n);k=p['optInROCPeriod'];return L,[[100*(e[i]-e[i-k])/e[i-k]if e[i-k]else Z]for i in range(k,len(e))]
  f=p['optInFastPeriod'];s=p['optInSlowPeriod'];e1=ema(rg,f);e2=ema(e1,f);ratios=[e1[i+f-1]/z if z else ONE for i,z in enumerate(e2)];return L,[[z]for z in [sum(ratios[t-s+1:t+1],Z)for t in range(s-1,len(ratios))]]
 if name=='rvir':
  pp=Path(__file__).resolve().parent.parent/'A_剩余18与非close接口_v6/oracle.py';sp=importlib.util.spec_from_file_location('acceptedRVI_reference',pp);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);b,up=m.recursive('rvi',h,p);bb,dn=m.recursive('rvi',l,p);assert b==bb==L;return L,[[(u[0]+d[0])/2]for u,d in zip(up,dn)]
 if name=='macdv':
  f=p['optInFastPeriod'];s=p['optInSlowPeriod'];sig=p['optInSignalPeriod'];first=L-(sig-1);fast=smooth_at(c,f,first);slow=smooth_at(c,s,first);av=ATR(h,l,c,s,first);line=[]
  for t in range(first,N):
   spread=fast[t]-slow[t];scale=max(abs(fast[t]),abs(slow[t]))*(s+1);line.append(100*spread/av[t]if not zero(spread,scale)and not zero(av[t],scale)and av[t]>=D(float.fromhex('0x1p-1022'))else Z)
  signals=ema(line,sig);return L,[[line[i+sig-1],z,line[i+sig-1]-z]for i,z in enumerate(signals)]
 if name=='wavetrend':
  n=p['optInChannelPeriod'];avg=p['optInAveragePeriod'];sig=p['optInSignalPeriod'];tp=[(hi+lo+cl)/3 for hi,lo,cl in zip(h,l,c)];e=ema(tp,n);dev=[abs(tp[t+n-1]-z)for t,z in enumerate(e)];dv=ema(dev,n);ci=[(tp[t+2*(n-1)]-e[t+n-1])/(D(.015)*z)if z>0 else Z for t,z in enumerate(dv)];wt=ema(ci,avg);ss=sma(wt,sig);return L,[[wt[i+sig-1],z]for i,z in enumerate(ss)]
 if name=='adosc':
  f=p['optInFastPeriod'];s=p['optInSlowPeriod'];ad=Z;fast=slow=Z
  for t in range(N):
   if h[t]>l[t]:ad+=((c[t]-l[t])-(h[t]-c[t]))/(h[t]-l[t])*v[t]
   if t==0:fast=slow=ad
   else:fast+=D(2)/(f+1)*(ad-fast);slow+=D(2)/(s+1)*(ad-slow)
   if t>=L:out.append([fast-slow])
  return L,out
 if name=='kvo':
  f=p['optInFastPeriod'];s=p['optInSlowPeriod'];sig=p['optInSignalPeriod'];prevtrend=1;prevsum=h[0]+l[0]+c[0];prevdm=h[0]-l[0];cm=Z;ef=es=signal=Z
  for t in range(1,N):
   sm=h[t]+l[t]+c[t];dm=h[t]-l[t];trend=1 if sm>prevsum else-1 if sm<prevsum else prevtrend;cm=prevdm+dm if t==1 or trend!=prevtrend else cm+dm;vf=v[t]*abs(2*dm/cm-1)*100*trend if cm else Z
   if t==1:ef=es=vf;line=Z;signal=Z
   else:ef+=D(2)/(f+1)*(vf-ef);es+=D(2)/(s+1)*(vf-es);line=ef-es;signal+=D(2)/(sig+1)*(line-signal)
   prevsum=sm;prevdm=dm;prevtrend=trend
   if t>=L:out.append([line,signal])
  return L,out
 raise ValueError(name)

def SAR(name,h,l,p):
 # Independent Decimal state chart. Registered SAREXT defaults only; shortoutput sign differs.
 up0=h[1]-h[0];dn0=l[0]-l[1];long=not(dn0>0 and dn0>up0);acc=D(p.get('optInAcceleration',p.get('optInAccelerationLong')));cap=D(p.get('optInMaximum',p.get('optInAccelerationMaxLong')));af=acc;ep=h[1]if long else l[1];sar=l[0]if long else h[0];prevhi=h[1];prevlo=l[1];out=[]
 for t in range(1,len(h)):
  hi=h[t];lo=l[t]
  if long:
   if lo<=sar:
    long=False;sar=max(ep,prevhi,hi);out.append([-sar if name=='sarext'else sar]);af=acc;ep=lo;sar=max(sar+af*(ep-sar),prevhi,hi)
   else:
    out.append([sar])
    if hi>ep:ep=hi;af=min(cap,af+acc)
    sar=min(sar+af*(ep-sar),prevlo,lo)
  else:
   if hi>=sar:
    long=True;sar=min(ep,prevlo,lo);out.append([sar]);af=acc;ep=hi;sar=min(sar+af*(ep-sar),prevlo,lo)
   else:
    out.append([-sar if name=='sarext'else sar])
    if lo<ep:ep=lo;af=min(cap,af+acc)
    sar=max(sar+af*(ep-sar),prevhi,hi)
  prevhi,prevlo=hi,lo
 return 1,out

def series(name,columns,p,lookback,kind,precision=80):
 with localcontext()as ctx:
  ctx.prec=precision;a={k:[D(x)for x in v]for k,v in columns.items()};N=len(next(iter(a.values())))
  if kind=='FINITE_WINDOW':return lookback,[finite(name,{k:v[:i+1]for k,v in a.items()},p)for i in range(lookback,N)]
  return recursive(name,a,p,lookback)
