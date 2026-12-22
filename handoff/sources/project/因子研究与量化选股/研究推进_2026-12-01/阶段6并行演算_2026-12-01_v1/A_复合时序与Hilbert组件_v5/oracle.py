"""Independent Decimal window formulas, cascades and direct-lag Hilbert FIR.

Never imports/executes the native C. Public frozen source determines definitions;
this is not independent economic-author validation or a different TA release.
"""
from decimal import Decimal,localcontext
import math
D=lambda x:Decimal.from_float(x)if isinstance(x,float)else Decimal(x)
Z=Decimal(0);ONE=Decimal(1)
def mean(x):return sum(x,Z)/len(x)
def div(a,b):return a/b if b else Decimal('NaN')if not a else Decimal('Infinity')if a>0 else Decimal('-Infinity')
def ema(seq,n,alpha=None):
 if n==1:return seq[:]
 if len(seq)<n:return[]
 k=D(2)/(n+1)if alpha is None else alpha;beta=ONE-k;z=mean(seq[:n]);out=[z]
 for x in seq[n:]:z=k*x+beta*z;out.append(z)
 return out

def atan(x):
 if x<0:return-atan(-x)
 if x>1:return PI/2-atan(1/x)
 if x>D('.4142135623730950488016887242096980785696718753769'):return PI/4+atan((x-1)/(x+1))
 term=x;total=x;i=1
 while True:
  term*=-x*x;delta=term/(2*i+1);total+=delta;i+=1
  if abs(delta)<D('1e-88'):return total

def _atan_small(x):
 term=x;s=x;i=1
 while True:
  term*=-x*x;add=term/(2*i+1);s+=add;i+=1
  if abs(add)<D('1e-90'):return s
with localcontext()as _ctx:
 _ctx.prec=90;PI=16*_atan_small(D(1)/5)-4*_atan_small(D(1)/239)
def sin(x):
 t=x;s=x;k=1
 while True:
  t*=-x*x/D((2*k)*(2*k+1));s+=t;k+=1
  if abs(t)<D('1e-88'):return s

def cos(x):return sin(PI/2-x)
def wma(y):return sum((D(i+1)*v for i,v in enumerate(y)),Z)/D(len(y)*(len(y)+1)//2)
def ols(y):
 n=len(y);xb=D(n-1)/2;mu=mean(y);m=sum(((D(i)-xb)*(v-mu)for i,v in enumerate(y)),Z)/sum(((D(i)-xb)**2 for i in range(n)),Z);return m,mu-m*xb

def finite(name,y,p):
 n=int(p.get('optInTimePeriod',1));tail=y[-n:];N=len(y)
 if name=='alma':
  m=int((D(p['optInOffset'])*D(n-1)).to_integral_value(rounding='ROUND_FLOOR'));sigma=D(n)/D(p['optInSigma']);w=[(-(D(i-m)**2)/(2*sigma*sigma)).exp()for i in range(n)];return[sum((a*b for a,b in zip(w,tail)),Z)/sum(w,Z)]
 if name=='hma':
  half=n//2;root=int(math.sqrt(n));diff=[2*wma(y[i-half+1:i+1])-wma(y[i-n+1:i+1])for i in range(N-root,N)];return[wma(diff)]
 if name=='cg':return[-div(sum((D(n-i)*v for i,v in enumerate(tail)),Z),sum(tail,Z))if sum(tail,Z)!=0 else-D(n+1)/2]
 if name=='cmou':
  delta=[b-a for a,b in zip(y[-n-1:-1],y[-n:])];up=sum((max(v,Z)for v in delta),Z);down=sum((max(-v,Z)for v in delta),Z);return[100*(up-down)/(up+down)if up+down>0 else Z]
 if name=='cti':
  xb=D(n-1)/2;mu=mean(tail);ss=sum(((v-mu)**2 for v in tail),Z);yy=sum(((D(i)-xb)**2 for i in range(n)),Z);xy=sum(((D(i)-xb)*(v-mu)for i,v in enumerate(tail)),Z);return[max(-ONE,min(ONE,xy/(ss*yy).sqrt()))if ss>0 else Z]
 if name=='dpo':return[y[-(n//2+2)]-mean(tail)]
 if name=='er':
  delta=abs(y[-1]-y[-n-1]);noise=sum((abs(b-a)for a,b in zip(y[-n-1:-1],y[-n:])),Z);return[min(ONE,delta/noise)if noise>0 else ONE]
 if name=='fosc':
  prev=y[-n-1:-1];m,b=ols(prev);return[100*(y[-1]-(b+m*n))/y[-1]if y[-1]!=0 else Z]
 if name=='vhf':
  noise=sum((abs(b-a)for a,b in zip(y[-n-1:-1],y[-n:])),Z);return[(max(tail)-min(tail))/noise if noise>0 else Z]
 if name in ['kurtosis','skew']:
  mu=mean(tail);dev=[v-mu for v in tail];m2=sum((v*v for v in dev),Z)
  if name=='skew':return[D(n)*D(n-1).sqrt()/D(n-2)*sum((v**3 for v in dev),Z)/(m2*m2.sqrt())if m2*m2.sqrt()>=D(float.fromhex('0x1.0000000000000p-1022'))else Z]
  sample=m2/(n-1);a=D(n*(n+1))/D((n-1)*(n-2)*(n-3));b=D(3*(n-1)**2)/D((n-2)*(n-3));return[a*div(sum((v**4 for v in dev),Z),sample*sample)-b]
 if name in ['sharpe','sortino']:
  returns=[(b-a)/a if a else Z for a,b in zip(y[-n-1:-1],y[-n:])];mu=mean(returns);annual=D(p['optInAnnualization']).sqrt()
  if name=='sharpe':var=sum(((r-mu)**2 for r in returns),Z)/(n-1);return[annual*div(mu-D(p['optInRiskFreeRate']),var.sqrt())]
  mar=D(p['optInMAR']);downs=[min(r-mar,Z)for r in returns];below=sum(r<mar for r in returns);above=sum(r>mar for r in returns);dev=mean([r*r for r in downs]);excess=mu-mar if below else D(above);return[annual*div(excess,dev.sqrt())]
 if name=='macdext':
  f=int(p['optInFastPeriod']);s=int(p['optInSlowPeriod']);signal=int(p['optInSignalPeriod']);f,s=min(f,s),max(f,s);vals=[mean(y[i-f+1:i+1])-mean(y[i-s+1:i+1])for i in range(N-signal,N)];sig=mean(vals);return[vals[-1],sig,vals[-1]-sig]
 mid=mean(tail)
 if name=='ma':return[mid]
 if name=='maenv':return[mid*(1+D(p['optInPercentUp'])/100),mid,mid*(1-D(p['optInPercentDn'])/100)]
 if name in ['bbands','bbw','percentb']:
  sd=mean([(v-mid)**2 for v in tail]).sqrt();hi=mid+sd*D(p['optInNbDevUp']);lo=mid-sd*D(p['optInNbDevDn'])
  if name=='bbands':return[hi,mid,lo]
  if name=='bbw':return[(hi-lo)/mid*100 if mid else Z]
  return[(y[-1]-lo)/(hi-lo)if hi!=lo else D('.5')]
 raise ValueError(name)

def recursive(name,x,p):
 n=int(p.get('optInTimePeriod',1));size=len(x)
 if name in ['dema','tema','trix','t3']:
  layers=[x]
  for i in range(6 if name=='t3'else 3 if name in ['tema','trix']else 2):layers.append(ema(layers[-1],n))
  k=6 if name=='t3'else 3 if name in ['tema','trix']else 2;beg=k*(n-1)+(1 if name=='trix'else 0);out=[]
  for t in range(beg,size):
   def at(i,t0=t):return layers[i][t0-i*(n-1)]
   if name=='dema':value=2*at(1)-at(2)
   elif name=='tema':value=at(3)+3*at(1)-3*at(2)
   elif name=='trix':prev=at(3,t-1);value=(at(3)/prev-1)*100 if prev else Z
   else:
    v=D(p['optInVFactor']);c1=-v**3;c2=3*(v*v-c1);c3=-6*v*v-3*(v-c1);c4=1+3*v-c1+3*v*v;value=c1*at(6)+c2*at(5)+c3*at(4)+c4*at(3)
   out.append([value])
  return beg,out
 if name in ['macd','macdfix','apo','ppo']:
  f,s=(12,26)if name=='macdfix'else sorted([int(p['optInFastPeriod']),int(p['optInSlowPeriod'])]);signal=int(p.get('optInSignalPeriod',1));slow=ema(x,s,D('.075')if name=='macdfix'else None);offset=s-f if name in ['macd','macdfix']else 0;fast=ema(x[offset:],f,D('.15')if name=='macdfix'else None);md=[fast[t-offset-(f-1)]-slow[t-(s-1)]for t in range(s-1,size)]
  if name=='apo':return s-1,[[v]for v in md]
  if name=='ppo':return s-1,[[100*v/slow[i]if abs(slow[i])>=D(1e-14)else Z]for i,v in enumerate(md)]
  sig=ema(md,signal);beg=(s-1)+(signal-1);return beg,[[md[i+signal-1],z,md[i+signal-1]-z]for i,z in enumerate(sig)]
 if name=='zlema':
  lag=(n-1)//2;z=[2*x[i]-x[i-lag]for i in range(lag,size)];return lag+n-1,[[v]for v in ema(z,n)]
 if name=='mcgd':
  z=x[0];out=[]
  for t,v in enumerate(x):
   if t:
    if z and v: z=z+(v-z)/(D(n)*(v/z)**4)
   if t>=n-1:out.append([z])
  return n-1,out
 if name=='ssf'or name.startswith('swak_'):
  piLiteral=D(3.14159265358979323846)
  if name=='ssf':
   radius=(-D(1.414)*D(3.14159)/n).exp();a1=2*radius*cos(D(1.414)*piLiteral/n);a2=-radius*radius;c0=(1-a1-a2)/2;start=3;prev=x[2];older=x[1];previous_input=x[2]
  else:
   start=0;prev=x[0]if name in ['swak_gauss','swak_butter']else Z;older=prev;previous_input=x[0];older_input=x[0]
   if name in ['swak_gauss','swak_butter','swak_2php']:
    b=D(2.415)*2*sin(piLiteral/n)**2;alpha=-b+(b*b+2*b).sqrt();om=1-alpha;a1=2*om;a2=-om*om;c0=alpha*alpha if name=='swak_gauss'else alpha*alpha/4 if name=='swak_butter'else(1-alpha/2)**2
   elif name=='swak_bp':
    w=2*piLiteral/n;angle=4*piLiteral*D(p['optInDelta'])/n;a=(1-sin(angle))/cos(angle);a1=cos(w)*(1+a);a2=-a;c0=(1-a)/2
   else:
    half=piLiteral/n;sh=sin(half);ch=cos(half);alpha=2*sh*(ch-sh)/(1-2*sh*sh);a1=1-alpha;a2=Z;c0=1-alpha/2
  beg=max(n-1,3)if name=='ssf'else 0;out=[]
  for t in range(start,size):
   v=x[t]
   if name=='ssf':drive=c0*(v+previous_input)
   elif name=='swak_gauss':drive=c0*v
   elif name=='swak_butter':drive=c0*(v+2*previous_input+older_input)
   elif name=='swak_2php':drive=c0*(v-2*previous_input+older_input)
   elif name=='swak_bp':drive=c0*(v-older_input)
   else:drive=c0*(v-previous_input)
   z=a1*prev+a2*older+drive;older,prev=prev,z;older_input=previous_input;previous_input=v
   if t>=beg:out.append([z])
  return beg,out
 if name in ['ht_phasor','ht_dcperiod']:return hilbert(name,x)
 raise ValueError(name)

def hilbert(name,x):
 # Four lag taps, shared across parities. No C three-slot ring copied.
 # Before t12 the Hilbert stage is zero even though WMA is already warmed.
 a=D(.0962);b=D(.5769);sm={};detr={};q1s={};i1s={};period=Z;smooth_period=Z;prevI=prevQ=Re=Im=Z;out=[]
 def fir(history,t):return a*(history.get(t,Z)-history.get(t-6,Z))+b*(history.get(t-2,Z)-history.get(t-4,Z))
 for t in range(12,len(x)):
  adj=D(.075)*period+D(.54);sm[t]=sum((D(j+1)*v for j,v in enumerate(x[t-3:t+1])),Z)*D(.1);detr[t]=fir(sm,t)*adj;q1s[t]=fir(detr,t)*adj;i1s[t]=detr.get(t-3,Z);ji=fir(i1s,t)*adj;jq=fir(q1s,t)*adj
  Q=D(.2)*(q1s[t]+ji)+D(.8)*prevQ;I=D(.2)*(i1s[t]-jq)+D(.8)*prevI;Re=D(.2)*(I*prevI+Q*prevQ)+D(.8)*Re;Im=D(.2)*(I*prevQ-Q*prevI)+D(.8)*Im;prevI,prevQ=I,Q;old=period
  if Im!=0 and Re!=0:period=2*PI/atan(Im/Re)
  period=min(period,D(1.5)*old);period=max(period,D(.67)*old);period=max(D(6),min(D(50),period));period=D(.2)*period+D(.8)*old;smooth_period=D(.33)*period+D(.67)*smooth_period
  if t>=32:out.append([i1s[t],q1s[t]]if name=='ht_phasor'else[smooth_period])
 return 32,out

def series(name,values,p,lookback,kind):
 with localcontext()as ctx:
  ctx.prec=80;x=[D(v)for v in values]
  if kind=='FINITE_WINDOW':return lookback,[finite(name,x[:i+1],p)for i in range(lookback,len(x))]
  return recursive(name,x,p)
