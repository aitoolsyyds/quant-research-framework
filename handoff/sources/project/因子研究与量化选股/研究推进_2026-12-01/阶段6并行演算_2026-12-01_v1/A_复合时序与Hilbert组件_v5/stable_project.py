"""Stable explicit project variants, not replacements for source diagnostic lanes."""
from fractions import Fraction
from decimal import Decimal,localcontext
import math
from stable_fosc import compute as fosc,VERSION as FOSC_VERSION
VERSIONS={n:n.upper()+'_STABLE_SAME_MATH_v1'for n in ['fosc','dpo','percentb','macdext','macd','macdfix','apo','ht_phasor']};VERSIONS['fosc']=FOSC_VERSION

def _smooth(seq,n,alpha=None):
 k=2./(n+1)if alpha is None else alpha;beta=1.-k;z=math.fsum(seq[:n])/n;out=[z]
 for x in seq[n:]:z=k*x+beta*z;out.append(z)
 return out

def endpoint(name,x,p):
 if name=='fosc':return[fosc(x,int(p['optInTimePeriod']))]
 if name in ['dpo','percentb']:
  n=int(p['optInTimePeriod']);q=list(map(Fraction.from_float,x[-n:]));mu=sum(q)/n
  if name=='dpo':return[float(q[-(n//2+2)]-mu)]
  var=sum((v-mu)**2 for v in q)/n
  if not var:return[.5]
  with localcontext()as ctx:
   ctx.prec=100;D=lambda v:Decimal(v.numerator)/v.denominator if isinstance(v,Fraction)else Decimal.from_float(v);sigma=D(var).sqrt();up=D(float(p['optInNbDevUp']));dn=D(float(p['optInNbDevDn']));den=(up+dn)*sigma
   return[float((D(q[-1]-mu)+dn*sigma)/den)if den else .5]
 if name=='macdext':
  f=int(p['optInFastPeriod']);s=int(p['optInSlowPeriod']);signal=int(p['optInSignalPeriod']);f,s=min(f,s),max(f,s);q=list(map(Fraction.from_float,x));diff=[sum(q[i-f+1:i+1])/f-sum(q[i-s+1:i+1])/s for i in range(len(q)-signal,len(q))];average=sum(diff)/signal;return[float(diff[-1]),float(average),float(diff[-1]-average)]
 if name in ['macd','macdfix','apo']:
  anchor=x[0];y=[v-anchor for v in x];f,s=(12,26)if name=='macdfix'else sorted([int(p['optInFastPeriod']),int(p['optInSlowPeriod'])]);signal=int(p.get('optInSignalPeriod',1));offset=s-f if name in ['macd','macdfix']else 0;slow=_smooth(y,s,.075 if name=='macdfix'else None);fast=_smooth(y[offset:],f,.15 if name=='macdfix'else None);diff=[fast[t-offset-f+1]-slow[t-s+1]for t in range(s-1,len(x))]
  if name=='apo':return[diff[-1]]
  sig=_smooth(diff,signal)[-1];return[diff[-1],sig,diff[-1]-sig]
 if name=='ht_phasor':return hilbert_decimal_parity(x)[-1]
 raise ValueError(name)

# Independent high precision pi (Chudnovsky), distinct from oracle Machin series.
def _pi():
 with localcontext()as ctx:
  ctx.prec=115;M=1;L=13591409;X=1;K=6;S=Decimal(L)
  for i in range(1,10):
   M=M*(K*K*K-16*K)//(i*i*i);L+=545140134;X*=-262537412640768000;S+=Decimal(M*L)/X;K+=12
  return 426880*Decimal(10005).sqrt()/S
PIP=_pi()
def _atan(x):
 if not x:return Decimal(0)
 if x<0:return-_atan(-x)
 factor=1
 while x>Decimal('.05'):
  x=x/(1+(1+x*x).sqrt());factor*=2
 term=x;total=x;i=1
 while True:
  term*=-x*x;delta=term/(2*i+1);total+=delta;i+=1
  if abs(delta)<Decimal('1e-108'):return total*factor

def hilbert_decimal_parity(values):
 with localcontext()as ctx:
  ctx.prec=100;D=Decimal.from_float;x=list(map(D,values));zero=Decimal(0);a=D(.0962);b=D(.5769);rings={name:[[zero]*3,[zero]*3]for name in ['d','q','ji','jq']};previous={name:[zero,zero]for name in rings};prior_input={name:[zero,zero]for name in rings};idx=0
  def filter_stage(name,value,parity,gain):
   ring=rings[name][parity];v=-ring[idx];ring[idx]=a*value;v+=a*value;v-=previous[name][parity];previous[name][parity]=b*prior_input[name][parity];v+=previous[name][parity];prior_input[name][parity]=value;return v*gain
  # Source's running 4-WMA, in Decimal100, initialized from firstthree and9warmbars.
  sub=x[0]+x[1]+x[2];weighted=x[0]+2*x[1]+3*x[2];trailing=zero;trail_idx=0
  def wma_step(value):
   nonlocal sub,weighted,trailing,trail_idx
   sub+=value;sub-=trailing;weighted+=4*value;trailing=x[trail_idx];trail_idx+=1;smooth=weighted*D(.1);weighted-=sub;return smooth
  for t in range(3,12):wma_step(x[t])
  period=zero;oldI=oldQ=Re=Im=zero;delay=[zero,zero,zero];out=[]
  for t in range(12,len(x)):
   gain=D(.075)*period+D(.54);sm=wma_step(x[t]);parity=t%2;det=filter_stage('d',sm,parity,gain);q=filter_stage('q',det,parity,gain);iphase=delay[0];ji=filter_stage('ji',iphase,parity,gain);jq=filter_stage('jq',q,parity,gain)
   if parity==0:idx=(idx+1)%3
   Q=D(.2)*(q+ji)+D(.8)*oldQ;I=D(.2)*(iphase-jq)+D(.8)*oldI;delay=delay[1:]+[det];Re=D(.2)*(I*oldI+Q*oldQ)+D(.8)*Re;Im=D(.2)*(I*oldQ-Q*oldI)+D(.8)*Im;oldI,oldQ=I,Q;prior=period
   if Im and Re:period=2*PIP/_atan(Im/Re)
   if period>D(1.5)*prior:period=D(1.5)*prior
   if period<D(.67)*prior:period=D(.67)*prior
   if period<6:period=Decimal(6)
   elif period>50:period=Decimal(50)
   period=D(.2)*period+D(.8)*prior
   if t>=32:out.append([float(iphase),float(q)])
  return out
