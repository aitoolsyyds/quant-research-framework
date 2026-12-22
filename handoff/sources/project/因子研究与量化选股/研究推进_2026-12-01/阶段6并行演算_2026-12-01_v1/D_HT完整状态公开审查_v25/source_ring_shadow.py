"""Separate C-parity/circular-buffer and running-WMA recurrence.
Shares ONLY Decimal pi/atan primitives with A's reference, not lag/state code.
This checks recurrence independence; it is not a third independent transcendental oracle.
"""
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from reference_full import pi,atan

def compute(values,kind):
 with localcontext()as c:
  c.prec=220;c.rounding=ROUND_HALF_EVEN;x=[D(v)for v in values];start=12 if kind=='MAMA'else 37
  sub=x[0]+x[1]+x[2];weighted=x[0]+2*x[1]+3*x[2];trailing=D(0);tail=0
  def step(t):
   nonlocal sub,weighted,trailing,tail
   sub+=x[t];sub-=trailing;weighted+=4*x[t];trailing=x[tail];tail+=1;s=weighted*D(.1);weighted-=sub;return s
  for t in range(3,start):step(t)
  buffers={key:{p:[D(0)]*3 for p in [0,1]}for key in ['d','q','ji','jq']};lastb={key:{p:D(0)for p in[0,1]}for key in buffers};lasti={key:{p:D(0)for p in[0,1]}for key in buffers};idx=0;delay2=[D(0),D(0)];delay3=delay2.copy();per=sp=I=Q=Re=Im=M=FM=oldphase=D(0);out=[]
  def hilbert(key,p,inp,gain):
   h=D(.0962)*inp;v=-buffers[key][p][idx];buffers[key][p][idx]=h;v+=h;v-=lastb[key][p];lastb[key][p]=D(.5769)*lasti[key][p];v+=lastb[key][p];lasti[key][p]=inp;return v*gain
  for t in range(start,len(x)):
   p=t%2;sm=step(t);gain=D(.075)*per+D(.54);det=hilbert('d',p,sm,gain);q1=hilbert('q',p,det,gain);i1=delay3[p];ji=hilbert('ji',p,i1,gain);jq=hilbert('jq',p,q1,gain)
   if p==0:idx=(idx+1)%3
   q2=D(.2)*(q1+ji)+D(.8)*Q;i2=D(.2)*(i1-jq)+D(.8)*I;delay3[1-p]=delay2[1-p];delay2[1-p]=det
   if kind=='MAMA':
    phase=atan(q1/i1)*180/pi()if i1 else D(0);delta=oldphase-phase;oldphase=phase;delta=max(D(1),delta);alpha=D(.5)if delta<=1 else max(D(.05),D(.5)/delta);M=alpha*x[t]+(1-alpha)*M;alpha*=D(.5);FM=alpha*M+(1-alpha)*FM
   Re=D(.2)*(i2*I+q2*Q)+D(.8)*Re;Im=D(.2)*(i2*Q-q2*I)+D(.8)*Im;I,Q=i2,q2;old=per
   if Im and Re:per=360/(atan(Im/Re)*(180/pi()))
   if per>D(1.5)*old:per=D(1.5)*old
   if per<D(.67)*old:per=D(.67)*old
   if per<6:per=D(6)
   elif per>50:per=D(50)
   per=D(.2)*per+D(.8)*old;sp=D(.33)*per+D(.67)*sp
   out.append({'ordinal':t,'smoothed':sm,'detrender':det,'Q1':q1,'I1':i1,'Re':Re,'Im':Im,'period':per,'smoothPeriod':sp,'MAMA':M,'FAMA':FM})
  return out
