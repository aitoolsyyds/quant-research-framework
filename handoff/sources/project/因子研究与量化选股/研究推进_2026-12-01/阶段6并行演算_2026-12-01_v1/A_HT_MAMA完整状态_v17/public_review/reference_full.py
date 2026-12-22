"""Independent Decimal full recurrence, adapted from frozen direct-lag reference.
No interval-engine calls; independent Moebius exact domain test. No native state input.
"""
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from decimal_primitives import pi
from functools import lru_cache

def atan(x):
 with localcontext()as ctx:
  ctx.prec=220
  if x<0:return -atan(-x)
  if x>1:return pi()/2-atan(1/x)
  halves=0
  while x>D(".2"):x=x/(1+(1+x*x).sqrt());halves+=1
  term=total=x
  for k in range(1,4000):
   term*=-x*x;delta=term/(2*k+1);total+=delta
   if abs(delta)<D("1e-240"):break
  return total*D(2)**halves
from domain_reference import zero as domain_zero

@lru_cache(maxsize=8192)
def sincos(x):
 with localcontext()as c:
  c.prec=220;p=pi();x=x-(x/(2*p)).to_integral_value(rounding='ROUND_HALF_EVEN')*2*p;st=s=x;ct=co=D(1)
  for k in range(1,400):
   st=-st*x*x/((2*k)*(2*k+1));ct=-ct*x*x/((2*k-1)*(2*k));s+=st;co+=ct
   if abs(st)+abs(ct)<D('1e-240'):break
  return +s,+co

def compute(values,kind,precision=220):
 with localcontext()as ctx:
  ctx.prec=precision;x=list(map(D,values));start=12 if kind=='MAMA'else 37;beg=32 if kind=='MAMA'else 63;sm={};det={};qq={};ii={};period=sp=prevI=prevQ=Re=Im=D(0);M=FM=oldmp=D(0);ph=D(0);si=le=D(0);days={0};prevavg=[D(0)]*3;out=[]
  # Expanded taps, rather than production paired differences.
  def fir(v,t):return D(.0962)*v.get(t,D(0))+D(.5769)*v.get(t-2,D(0))-D(.5769)*v.get(t-4,D(0))-D(.0962)*v.get(t-6,D(0))
  for t in range(start,len(x)):
   gain=D(.075)*period+D(.54);sm[t]=sum((D(i+1)*a for i,a in enumerate(x[t-3:t+1])),D(0))*D(.1);det[t]=fir(sm,t)*gain;qq[t]=fir(det,t)*gain;ii[t]=det.get(t-3,D(0));ji=fir(ii,t)*gain;jq=fir(qq,t)*gain;Q=D(.2)*(qq[t]+ji)+D(.8)*prevQ;I=D(.2)*(ii[t]-jq)+D(.8)*prevI;Re=D(.2)*(I*prevI+Q*prevQ)+D(.8)*Re;Im=D(.2)*(I*prevQ-Q*prevI)+D(.8)*Im;prevI,prevQ=I,Q;previous_period=period
   if Im and Re:period=2*pi()/atan(Im/Re)
   period=min(period,D(1.5)*previous_period);period=max(period,D(.67)*previous_period);period=max(D(6),min(D(50),period));period=D(.2)*period+D(.8)*previous_period;sp=D(.33)*period+D(.67)*sp
   if kind=='MAMA':
    mp=atan(qq[t]/ii[t])*180/pi()if ii[t]else D(0);delta=max(D(1),oldmp-mp);oldmp=mp;alpha=max(D(.05),D(.5)/delta)if delta>1 else D(.5);M=alpha*x[t]+(1-alpha)*M;FM=alpha*D(.5)*M+(1-alpha*D(.5))*FM;entry={'ordinal':t,'MAMA':[+M,+FM],'N':None}
   else:
    n=int(sp+D(.5));oldphase=ph;oldsi,oldle=si,le;w=[sm.get(t-j,D(0))for j in range(n)]
    if n<1:ph=si=le=None
    else:
     rz=domain_zero(tuple(F(v)-F(w[-j%n])for j,v in enumerate(w)),n)if n>1 else True;iz=domain_zero(tuple(F(v)+F(w[-j%n])for j,v in enumerate(w)),n)if n>1 else w[0]==0
     if rz and iz:ph=si=le=None
     else:
      real=imag=D(0)
      for j,v in enumerate(w):a,b=sincos(D(j)*2*pi()/n);real+=a*v;imag+=b*v
      if rz:real=D(0)
      if iz:imag=D(0)
      if imag:ph=atan(real/imag)*180/pi()
      elif ph is not None:
       if real<0:ph-=90
       elif real>0:ph+=90
      if ph is not None:
       ph+=90;ph+=360/sp
       if imag<0:ph+=180
       if ph>315:ph-=360
       si,_=sincos(ph*pi()/180);le,_=sincos((ph+45)*pi()/180)
      else:si=le=None
    a=sum(x[t-n+1:t+1],D(0))/n if n else D(0);tl=(4*a+3*prevavg[0]+2*prevavg[1]+prevavg[2])/10;prevavg=[a]+prevavg[:2]
    cross={False,True}if si is None or le is None or oldsi is None or oldle is None else{(si>le and oldsi<=oldle)or(si<le and oldsi>=oldle)}
    increment={False,True}if ph is None or oldphase is None else{D(.67)*360/sp<ph-oldphase<D(1.5)*360/sp};override=bool(tl and abs((sm[t]-tl)/tl)>=D(.015));newdays=set();modes=set()
    for d in days:
     for crossing in cross:
      nd=1 if crossing else d+1;newdays.add(nd);base=0 if crossing or nd<D(.5)*sp else 1
      for inc in increment:modes.add(1 if override else 0 if inc else base)
    days=newdays;mode=next(iter(modes))if len(modes)==1 else None;entry={'ordinal':t,'HT_DCPHASE':[ph],'HT_SINE':[si,le],'HT_TRENDMODE':[mode],'N':n}
   if t>=beg:out.append(entry)
  return out
