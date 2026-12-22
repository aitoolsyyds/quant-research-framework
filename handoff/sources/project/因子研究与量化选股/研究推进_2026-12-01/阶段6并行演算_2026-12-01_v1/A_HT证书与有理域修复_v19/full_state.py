"""Full price-to-state interval prototype. No native intermediate is used.
Source parameters/seeds retained. Undefined phase propagates possible trend histories.
"""
from fractions import Fraction as F
from math import isfinite,factorial
from frozen_dependencies import I,S,pi_interval,atan_interval,trig_weight
from phase_domain_v19 import certify as exact_domain

Z=I.point(0);ONE=I.point(1)
def C(x):return I.point(x)
def hull(v):return I(min(x.lo for x in v),max(x.hi for x in v))
def minimum(a,b):return I(min(a.lo,b.lo),min(a.hi,b.hi))
def maximum(a,b):return I(max(a.lo,b.lo),max(a.hi,b.hi))
def absolute(a):return a if a.lo>=0 else-a if a.hi<=0 else I(0,max(-a.lo,a.hi))
def signs_nonzero(a):return a.lo>0 or a.hi<0
def exact_zero(a):return a.lo==a.hi==0
def bounds_bool_less(a,b,eq=False):
 if (a.hi<=b.lo if eq else a.hi<b.lo):return {True}
 if (a.lo>b.hi if eq else a.lo>=b.hi):return {False}
 return {False,True}
def bool_and(a,b):return {x and y for x in a for y in b}
def bool_or(a,b):return {x or y for x in a for y in b}
def numeric(a):
 if a is None:return {'status':'UNDEFINED_OR_UNCERTIFIED_STATE','raw':None}
 l,u=a.fractions();mid=(l+u)/2
 try:v=float(mid)
 except OverflowError:return {'status':'OUTPUT_OUTSIDE_FLOAT_RANGE','raw':None,'interval':a.record()}
 if not isfinite(v):return {'status':'OUTPUT_OUTSIDE_FLOAT_RANGE','raw':None,'interval':a.record()}
 error=max(abs(F(v)-l),abs(F(v)-u))
 # For0<=rtol<1, |v-x|-rtol|x| decreases to v then increases.
 # Therefore checking both endpoints proves the same reference-relative bound
 # for every exact real x in [l,u], including intervals crossing zero.
 atol,rtol=F(1,10**12),F(1,10**10)
 ok=all(abs(F(v)-endpoint)<=atol+rtol*abs(endpoint)for endpoint in (l,u))
 return {'status':'CERTIFIED'if ok else'ERROR_BOUND_EXCEEDS_FIXED_TOL','raw':v if ok else None,'midpoint_diagnostic':v,'interval':a.record(),'max_float_error_hex':[hex(error.numerator),hex(error.denominator)]}

def trig_angle(degrees):
 # Subtract an arbitrary whole number of turns. This does not change sine/cosine.
 x=degrees*pi_interval()/C(180);p=pi_interval();mid=F(x.lo+x.hi,2*S);pmid=F(p.lo+p.hi,2*S);turn=int(mid/(2*pmid)+F(1,2))if mid>=0 else-int(-mid/(2*pmid)+F(1,2));x=x-p*C(2*turn)
 if max(abs(x.lo),abs(x.hi))>4*S:return I(-S,S),I(-S,S)
 xx=x*x;st=ss=x;ct=cc=ONE
 for k in range(1,81):st=-(st*xx/C((2*k)*(2*k+1)));ss=ss+st;ct=-(ct*xx/C((2*k-1)*(2*k)));cc=cc+ct
 es=I.point(F(4)**163/factorial(163)).hi;ec=I.point(F(4)**162/factorial(162)).hi
 return I(max(-S,ss.lo-es),min(S,ss.hi+es)),I(max(-S,cc.lo-ec),min(S,cc.hi+ec))

def projection(window,N):
 if N==0:return Z,Z,True,True
 if N==1:return Z,window[0],True,exact_zero(window[0])
 anchor=window[0];s=co=Z
 for j,x in enumerate(window):
  value=Z if j==0 else x-anchor;sw,cw=trig_weight(j,N);s=s+value*sw;co=co+value*cw
 exact=all(x.lo==x.hi for x in window);sz=cz=False
 if exact:
  w=[F(x.lo,S)for x in window];sv=[v-w[-j%N]for j,v in enumerate(w)];cv=[v+w[-j%N]for j,v in enumerate(w)];sz=exact_domain(sv,N)['zero_exact'];cz=exact_domain(cv,N)['zero_exact']
  if sz:s=Z
  if cz:co=Z
 return s,co,sz,cz

def period_update(old,Re,Im):
 label='CERTIFIED_NONZERO_RELATION'
 if exact_zero(Re)or exact_zero(Im):candidate=old;label='EXACT_ZERO_RELATION_HOLD'
 elif signs_nonzero(Re)and signs_nonzero(Im):
  a=atan_interval(Im/Re)
  if signs_nonzero(a):candidate=pi_interval()*C(2)/a
  else:candidate=None
 else:candidate=None
 if candidate is None:
  # Source min(rate1.5) then max(rate.67) constrains every possible candidate.
  candidate=I((old*C(.67)).lo,(old*C(1.5)).hi);label='UNCERTIFIED_RELATION_RATE_HULL'
 candidate=minimum(candidate,old*C(1.5));candidate=maximum(candidate,old*C(.67));candidate=maximum(C(6),minimum(C(50),candidate))
 return C(.2)*candidate+C(.8)*old,label

def phase_step(history,t,N,sp,previous_phase):
 w=[history.get(t-j,Z)for j in range(N)];rp,ip,rz,iz=projection(w,N)
 if rz and iz:return None,None,None,{'status':'EXACT_ZERO_PROJECTION_PHASE_UNDEFINED','N':N,'real':rp.record(),'imag':ip.record()}
 if iz:
  if previous_phase is None:return None,None,None,{'status':'PREVIOUS_PHASE_UNDEFINED','N':N}
  if rp.lo>0:base=previous_phase+C(90)
  elif rp.hi<0:base=previous_phase-C(90)
  else:return None,None,None,{'status':'REAL_SIGN_UNCERTIFIED_WITH_EXACT_IMAG_ZERO','N':N}
 elif signs_nonzero(ip):base=atan_interval(rp/ip)*C(180)/pi_interval()
 else:return None,None,None,{'status':'IMAG_SIGN_UNCERTIFIED','N':N}
 unwrapped=base+C(90)+C(360)/sp
 if ip.hi<0:unwrapped=unwrapped+C(180)
 elif ip.lo<0:return None,None,None,{'status':'QUADRANT_UNCERTIFIED','N':N}
 if unwrapped.lo>315*S:phase=unwrapped-C(360);wrap='SUBTRACT360_CERTIFIED'
 elif unwrapped.hi<=315*S:phase=unwrapped;wrap='NO_WRAP_CERTIFIED'
 else:phase=hull([unwrapped,unwrapped-C(360)]);wrap='UNCERTIFIED_WRAP_HULL'
 sine,_=trig_angle(unwrapped);lead,_=trig_angle(unwrapped+C(45))
 return phase,sine,lead,{'status':'VALID_OR_ENCLOSED_PHASE','N':N,'real':rp.record(),'imag':ip.record(),'wrap':wrap}

def compute(values,kind,progress=None):
 assert kind in ['MAMA','HT'];x=[C(F(v))for v in values];start=12 if kind=='MAMA'else 37;output_start=32 if kind=='MAMA'else 63
 sm={};det={};q1={};i1={};period=sp=prevI=prevQ=Re=Im=Z;M=FAMA=prev_mama_phase=Z;phase=Z;sine=lead=Z;days={0};averages=[Z,Z,Z];out=[];traces=[]
 def fir(seq,t):return C(.0962)*(seq.get(t,Z)-seq.get(t-6,Z))+C(.5769)*(seq.get(t-2,Z)-seq.get(t-4,Z))
 for t in range(start,len(x)):
  gain=C(.075)*period+C(.54);sm[t]=sum((C(j+1)*v for j,v in enumerate(x[t-3:t+1])),Z)*C(.1);det[t]=fir(sm,t)*gain;q1[t]=fir(det,t)*gain;i1[t]=det.get(t-3,Z);ji=fir(i1,t)*gain;jq=fir(q1,t)*gain
  Q=C(.2)*(q1[t]+ji)+C(.8)*prevQ;I2=C(.2)*(i1[t]-jq)+C(.8)*prevI;Re=C(.2)*(I2*prevI+Q*prevQ)+C(.8)*Re;Im=C(.2)*(I2*prevQ-Q*prevI)+C(.8)*Im;prevI,prevQ=I2,Q;period,plabel=period_update(period,Re,Im);sp=C(.33)*period+C(.67)*sp
  trace={'ordinal':t,'smoothed':sm[t].record(),'detrender':det[t].record(),'I1':i1[t].record(),'Q1':q1[t].record(),'Re':Re.record(),'Im':Im.record(),'period':period.record(),'smoothPeriod':sp.record(),'period_branch':plabel}
  if kind=='MAMA':
   if exact_zero(i1[t]):mphase=Z;phase_branch='EXACT_I1_ZERO'
   elif signs_nonzero(i1[t]):mphase=atan_interval(q1[t]/i1[t])*C(180)/pi_interval();phase_branch='CERTIFIED_I1_NONZERO'
   else:mphase=I(-90*S,90*S);phase_branch='I1_SIGN_UNCERTIFIED_HULL'
   delta=maximum(ONE,prev_mama_phase-mphase);prev_mama_phase=mphase;alpha=maximum(C(.05),C(.5)/delta)
   M=M+alpha*(x[t]-M);FAMA=FAMA+(alpha*C(.5))*(M-FAMA)
   trace.update(mama_phase=mphase.record(),phase_branch=phase_branch,alpha=alpha.record(),MAMA=M.record(),FAMA=FAMA.record());entry={'ordinal':t,'MAMA':[numeric(M),numeric(FAMA)]}
  else:
   nlo=(sp.lo+S//2)//S;nhi=(sp.hi+S//2)//S;Ns=list(range(max(0,nlo),min(50,nhi)+1));previous_phase=phase;previous_sine=sine;previous_lead=lead
   if nlo==nhi and 0<=nlo<=50:phase,sine,lead,phaseinfo=phase_step(sm,t,nlo,sp,previous_phase)
   else:phase=sine=lead=None;phaseinfo={'status':'ADAPTIVE_N_UNCERTIFIED','N_range':[nlo,nhi]}
   avgs=[]
   for n in Ns:
    if n>t+1:continue
    avgs.append(sum(x[t-n+1:t+1],Z)/C(n)if n else Z)
   avg=hull(avgs)if avgs else None
   if avg is not None and all(a is not None for a in averages):tl=(C(4)*avg+C(3)*averages[0]+C(2)*averages[1]+averages[2])/C(10)
   else:tl=None
   averages=[avg]+averages[:2]
   d=sine-lead if sine is not None and lead is not None else I(-2*S,2*S);pd=previous_sine-previous_lead if previous_sine is not None and previous_lead is not None else I(-2*S,2*S)
   cross=bool_or(bool_and(bounds_bool_less(Z,d),bounds_bool_less(pd,Z,True)),bool_and(bounds_bool_less(d,Z),bounds_bool_less(Z,pd,True)))
   inc={False,True}if phase is None or previous_phase is None else bool_and(bounds_bool_less(C(.67)*C(360)/sp,phase-previous_phase),bounds_bool_less(phase-previous_phase,C(1.5)*C(360)/sp))
   if tl is None:override={False,True}
   elif exact_zero(tl):override={False}
   elif signs_nonzero(tl):override=bounds_bool_less(C(.015),absolute((sm[t]-tl)/tl),True)
   else:override={False,True}
   modes=set();nextdays=set()
   for day in days:
    for crossed in cross:
     nd=1 if crossed else day+1;nextdays.add(nd);short=bounds_bool_less(C(nd),C(.5)*sp)
     for isshort in short:
      base=0 if crossed or isshort else 1
      for increment in inc:
       for force in override:modes.add(1 if force else 0 if increment else base)
   days=nextdays;mode=next(iter(modes))if len(modes)==1 else None
   trace.update(phase=phase.record()if phase is not None else None,phase_branch=phaseinfo,trendline=tl.record()if tl else None,days_possible=sorted(days),cross_possible=sorted(cross),phase_increment_possible=sorted(inc),override_possible=sorted(override),mode_possible=sorted(modes))
   entry={'ordinal':t,'HT_DCPHASE':[numeric(phase)],'HT_SINE':[numeric(sine),numeric(lead)],'HT_TRENDMODE':[{'status':'CERTIFIED_INTEGER'if mode is not None else'UNCERTIFIED_PHASE_HISTORY_COUNTER_OR_OVERRIDE','raw':mode,'possible':sorted(modes)}]}
  if t>=output_start:out.append(entry)
  traces.append(trace)
  if progress and(t+1)%64==0:progress({'kind':kind,'ordinal':t,'period_relation':plabel,'phase_or_mama_status':[v['status']for v in entry.get('MAMA',entry.get('HT_DCPHASE',[]))]})
 return {'kind':kind,'start':start,'lookback':output_start,'outputs':out,'states':traces}
