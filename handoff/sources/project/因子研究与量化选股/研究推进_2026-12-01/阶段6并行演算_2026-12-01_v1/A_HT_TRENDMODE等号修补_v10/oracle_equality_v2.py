"""Independent direct windows/Decimal80 cascades and direct-lag FIR.
Not a call back into C. Helpers are pinned previous independently accepted pure math.
"""
import sys,importlib.util,math
sys.dont_write_bytecode=True
from pathlib import Path
from decimal import Decimal,localcontext
from functools import lru_cache
from fractions import Fraction
p=Path(__file__).resolve().parent.parent/'A_复合时序与Hilbert组件_v5/oracle.py'
s=importlib.util.spec_from_file_location('accepted_math_helpers_v5',p);h=importlib.util.module_from_spec(s);s.loader.exec_module(h)
D=h.D;Z=h.Z;ONE=h.ONE;mean=h.mean;ema=h.ema;PI=h.PI;atan=h.atan;sin=h.sin;cos=h.cos

def atan(x):
    # Half-angle reduction avoids the old truncated sqrt(2)-1 threshold cycle.
    if x<0:return -atan(-x)
    if x>1:return PI/2-atan(1/x)
    k=0
    while x>D('.25'):x=x/(1+(1+x*x).sqrt());k+=1
    term=x;total=x;j=1
    while True:
        term*=-x*x;delta=term/(2*j+1);total+=delta;j+=1
        if abs(delta)<D('1e-88'):return total*(2**k)

def wilder(x,n):
    if len(x)<n:return []
    value=mean(x[:n]);out=[value]
    for a in x[n:]:value=(value*(n-1)+a)/n;out.append(value)
    return out

def rsi(x,n,cmo=False):
    ds=[b-a for a,b in zip(x,x[1:])];g=wilder([max(v,Z)for v in ds],n);l=wilder([max(-v,Z)for v in ds],n)
    return [100*(a-b)/(a+b)if a+b else Z for a,b in zip(g,l)]if cmo else[100*a/(a+b)if a+b else D(50)for a,b in zip(g,l)]
def rocs(x,n):return [100*(b-a)/a if a else Z for a,b in zip(x,x[n:])]
def smas(x,n):return [mean(x[i-n+1:i+1])for i in range(n-1,len(x))]
def finite(name,x,p):
    if name=='coppock':
        r1=int(p['optInROC1Period']);r2=int(p['optInROC2Period']);n=int(p['optInWMAPeriod']);base=max(r1,r2)
        vals=[(100*(x[t]-x[t-r1])/x[t-r1]if x[t-r1]else Z)+(100*(x[t]-x[t-r2])/x[t-r2]if x[t-r2]else Z)for t in range(len(x)-n,len(x))]
        return [h.wma(vals)]
    if name in ['kst','kstext']:
        r=[int(p['optInROC'+str(i)+'Period'])for i in range(1,5)];m=[int(p['optIn'+('MA'if name=='kstext'else'SMA')+str(i)+'Period'])for i in range(1,5)];n=int(p['optInSignalPeriod'])
        values=[]
        for t in range(len(x)-n,len(x)):
            values.append(sum((D(i+1)*mean([100*(x[j]-x[j-r[i]])/x[j-r[i]]if x[j-r[i]]else Z for j in range(t-m[i]+1,t+1)])for i in range(4)),Z))
        return [values[-1],mean(values)]
    raise ValueError(name)

def recursive(name,x,p):
    n=int(p.get('optInTimePeriod',1));N=len(x)
    if name=='kama':
        z=x[n-1];out=[]
        for t in range(n,N):
            change=x[t]-x[t-n];noise=sum((abs(x[j]-x[j-1])for j in range(t-n+1,t+1)),Z);er=ONE if noise<=0 or noise<=change else min(ONE,abs(change)/noise);sc=(er*(D(2)/3-D(2)/31)+D(2)/31)**2;z+=(x[t]-z)*sc;out.append([z])
        return n,out
    if name=='vidya':
        m=int(p['optInCMOPeriod']);z=x[0];out=[]
        for t in range(1,N):
            ds=[x[j]-x[j-1]for j in range(max(1,t-m+1),t+1)];up=sum((max(d,Z)for d in ds),Z);dn=sum((max(-d,Z)for d in ds),Z);k=D(2)/(n+1)*abs(up-dn)/(up+dn)if up+dn else Z;z+=k*(x[t]-z)
            if t>=m:out.append([z])
        return m,out
    if name=='cmo':return n,[[v]for v in rsi(x,n,True)]
    if name=='crsi':
        a=int(p['optInTimePeriod']);b=int(p['optInStreakPeriod']);rank=int(p['optInRankPeriod']);streak=[];z=Z
        for i in range(1,N):z=(z+1 if z>0 else ONE)if x[i]>x[i-1]else(z-1 if z<0 else-ONE)if x[i]<x[i-1]else Z;streak.append(z)
        pr=rsi(x,a);sr=rsi(streak,b);roc=[(x[i]-x[i-1])/x[i-1]if x[i-1]else Z for i in range(1,N)];beg=max(a,b+1,rank+1)
        return beg,[[(pr[t-a]+sr[t-b-1]+D(100)*sum(v<roc[t-1]for v in roc[t-rank-1:t-1])/rank)/3]for t in range(beg,N)]
    if name=='dosc':
        r=int(p['optInTimePeriod']);a=int(p['optInFirstPeriod']);b=int(p['optInSecondPeriod']);s=int(p['optInSignalPeriod']);v=ema(ema(rsi(x,r),a),b);avg=smas(v,s);beg=r+a+b+s-3
        return beg,[[v[i+s-1]-u]for i,u in enumerate(avg)]
    if name=='stochrsi':
        r=int(p['optInTimePeriod']);k=int(p['optInFastK_Period']);d=int(p['optInFastD_Period']);rs=rsi(x,r);ks=[]
        for t in range(k-1,len(rs)):
            lo=min(rs[t-k+1:t+1]);hi=max(rs[t-k+1:t+1]);diff=hi-lo;eps=D(1e-14)*(abs(hi)+abs(lo));ks.append(Z if -eps<diff<eps else 100*(rs[t]-lo)/diff if diff else Z)
        ds=smas(ks,d);beg=r+k+d-2
        return beg,[[ks[t+d-1],v]for t,v in enumerate(ds)]
    if name=='tsi':
        a=int(p['optInFirstPeriod']);b=int(p['optInSecondPeriod']);ds=[u-v for v,u in zip(x,x[1:])];num=ema(ema(ds,a),b);den=ema(ema([abs(v)for v in ds],a),b)
        return a+b-1,[[100*u/v if v>0 else Z]for u,v in zip(num,den)]
    if name=='rvi':
        m=int(p['optInStdDevPeriod']);up=[];dn=[]
        for t in range(m-1,N):
            win=x[t-m+1:t+1];mu=mean(win);sig=mean([(v-mu)**2 for v in win]).sqrt();delta=x[t]-x[t-1];up.append(sig if delta>0 else Z);dn.append(sig if delta<0 else Z)
        return m+n-2,[[100*u/(u+v)if u+v else D(50)]for u,v in zip(wilder(up,n),wilder(dn,n))]
    if name=='stc':
        f=int(p['optInFastPeriod']);s=int(p['optInSlowPeriod']);cy=int(p['optInCyclePeriod']);f,s=min(f,s),max(f,s)
        # Exact rational seeds/EMA and extrema so mathematically zero ranges stay zero.
        xx=[Fraction(v)for v in x]
        def fe(v,n):
            z=sum(v[:n])/n;out=[z];k=Fraction(2,n+1)
            for a in v[n:]:z+=k*(a-z);out.append(z)
            return out
        mac=[a-b for a,b in zip(fe(xx[s-f:],f),fe(xx,s))]
        def stochsmooth(v):
            frac=Fraction(0);z=Fraction(0);out=[]
            for t in range(cy-1,len(v)):
                win=v[t-cy+1:t+1];lo=min(win);hi=max(win)
                if hi>lo:frac=100*(v[t]-lo)/(hi-lo)
                z=frac if t==cy-1 else (z+frac)/2;out.append(z)
            return out
        return s-1+2*(cy-1),[[D(v.numerator)/D(v.denominator)]for v in stochsmooth(stochsmooth(mac))]
    if name=='mama' or name.startswith('ht_'):return hilbert(name,x,p)
    raise ValueError(name)

@lru_cache(maxsize=8)
def hilbert_context(values,start):
    # Direct 0/2/4/6 taps, not the source odd/even3-slot buffer.
    sm={};detr={};q1={};i1={};period=Z;sp=Z;prevI=prevQ=Re=Im=Z;out=[]
    def fir(v,t):return D(.0962)*(v.get(t,Z)-v.get(t-6,Z))+D(.5769)*(v.get(t-2,Z)-v.get(t-4,Z))
    for t in range(start,len(values)):
        gain=D(.075)*period+D(.54);sm[t]=sum((D(i+1)*v for i,v in enumerate(values[t-3:t+1])),Z)*D(.1);detr[t]=fir(sm,t)*gain;q1[t]=fir(detr,t)*gain;i1[t]=detr.get(t-3,Z);ji=fir(i1,t)*gain;jq=fir(q1,t)*gain
        Q=D(.2)*(q1[t]+ji)+D(.8)*prevQ;I=D(.2)*(i1[t]-jq)+D(.8)*prevI;Re=D(.2)*(I*prevI+Q*prevQ)+D(.8)*Re;Im=D(.2)*(I*prevQ-Q*prevI)+D(.8)*Im;prevI,prevQ=I,Q;old=period
        if Im and Re:period=2*PI/atan(Im/Re)
        period=min(period,D(1.5)*old);period=max(period,D(.67)*old);period=max(D(6),min(D(50),period));period=D(.2)*period+D(.8)*old;sp=D(.33)*period+D(.67)*sp
        out.append((t,sm[t],i1[t],q1[t],sp))
    return out

@lru_cache(maxsize=8)
def phase_context(values):
    history={};phase=Z;avgprev=[Z,Z,Z];days=0;sine=lead=Z;out=[]
    for t,sm,i,q,sp in hilbert_context(values,37):
        history[t]=sm;count=int(sp+D(.5));oldphase=phase;real=imag=Z
        if count:
            for j in range(count):
                angle=D(j)*2*PI/count;v=history.get(t-j,Z);real+=sin(angle)*v;imag+=cos(angle)*v
        if abs(imag)>0:phase=atan(real/imag)*180/PI
        elif abs(imag)<=D(.01):
            if real<0:phase-=90
            elif real>0:phase+=90
        phase+=90;phase+=360/sp
        if imag<0:phase+=180
        if phase>315:phase-=360
        olds,oldl=sine,lead;sine=sin(phase*PI/180);lead=sin((phase+45)*PI/180)
        avg=mean(values[t-count+1:t+1])if count else Z;trendline=(4*avg+3*avgprev[0]+2*avgprev[1]+avgprev[2])/10;avgprev=[avg]+avgprev[:2];trend=1
        if (sine>lead and olds<=oldl)or(sine<lead and olds>=oldl):days=0;trend=0
        days+=1
        if days<D(.5)*sp:trend=0
        if sp and D(.67)*360/sp<phase-oldphase<D(1.5)*360/sp:trend=0
        if trendline and abs((sm-trendline)/trendline)>=D(.015):trend=1
        out.append((t,trendline,phase,sine,lead,D(trend)))
    return out

def hilbert(name,x,p):
    if name=='mama':
        phase=Z;m=f=Z;out=[]
        for t,sm,i,q,sp in hilbert_context(tuple(x),12):
            aphase=atan(q/i)*180/PI if i else Z;delta=max(ONE,phase-aphase);phase=aphase;alpha=max(D(p['optInSlowLimit']),D(p['optInFastLimit'])/delta)if delta>1 else D(p['optInFastLimit']);m=alpha*x[t]+(1-alpha)*m;f=alpha*D(.5)*m+(1-alpha*D(.5))*f
            if t>=32:out.append([m,f])
        return 32,out
    if name=='ht_trendline':
        prev=[Z,Z,Z];out=[]
        for t,sm,i,q,sp in hilbert_context(tuple(x),37):
            count=int(sp+D(.5));a=mean(x[t-count+1:t+1])if count else Z;v=(4*a+3*prev[0]+2*prev[1]+prev[2])/10;prev=[a]+prev[:2]
            if t>=63:out.append([v])
        return 63,out
    out=[]
    for t,tl,ph,si,lead,mode in phase_context(tuple(x)):
        if t>=63:out.append([ph]if name=='ht_dcphase'else[si,lead]if name=='ht_sine'else[mode])
    return 63,out

def series(name,values,p,lookback,kind):
    with localcontext()as ctx:
        ctx.prec=80;x=[D(v)for v in values]
        if kind=='FINITE_WINDOW':return lookback,[finite(name,x[:i+1],p)for i in range(lookback,len(x))]
        return recursive(name,x,p)
