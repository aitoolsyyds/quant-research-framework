from pathlib import Path
from decimal import Decimal,localcontext
from fractions import Fraction
import json,math,random
from native import C,call
from oracle import series,D,PI,sin,cos,atan
from stable_fosc import exact,compute,VERSION
H=Path(__file__).resolve().parent;checks=[];limits=[]
def good(v,q,hilbert=False):return abs(Decimal.from_float(v)-q)<=Decimal('1e-8'if hilbert else'1e-12')+Decimal('1e-9'if hilbert else'1e-10')*abs(q)
# Direct-lag FIR vs independent parity history cache, fixed gain1.
a=.0962;b=.5769
for label,inp in [('impulse',[1.]+[0.]*15),('constant',[7.]*20),('ramp',[float(i)for i in range(20)])]:
 hist={};even=[0.,0.,0.];odd=[0.,0.,0.];prev={0:0.,1:0.};prev_input={0:0.,1:0.};ring=0;ys=[]
 for t,x in enumerate(inp):
  parity=t%2;buf=even if parity==0 else odd;z=-buf[ring];buf[ring]=a*x;z+=a*x;z-=prev[parity];prev[parity]=b*prev_input[parity];z+=prev[parity];prev_input[parity]=x;hist[t]=x;direct=a*(hist[t]-hist.get(t-6,0.))+b*(hist.get(t-2,0.)-hist.get(t-4,0.));assert abs(z-direct)<1e-13;ys.append(z)
  if parity==0:ring=(ring+1)%3
 # Source increments ring after evenbar; choice of firstparity is shifted but lag spacing remains6.
 if label=='impulse':
  expected=[a,0.,b,0.,-b,0.,-a]+[0.]*9;assert all(abs(x-y)<1e-14 for x,y in zip(ys,expected))
 if label=='constant':assert all(abs(x)<1e-14 for x in ys[6:])
 if label=='ramp':assert all(abs(x-(6*a+2*b))<1e-13 for x in ys[6:])
 checks.append({'case':'Hilbert_fourlag_manual_'+label,'passed':True,'outputs':ys})
# Zero-input DCPERIOD closed response of period/smoothing recursion, independentofnative/referencecode.
with localcontext()as ctx:
 ctx.prec=80
 nvalues=100;_,out=call('TALIB::HT_DCPERIOD',[0.]*nvalues);q=D('.8');s=D('.67');k=D('.33');expected=[]
 for t in range(32,nvalues):
  count=t-11;cycle=D(6)*(1-q**count);smooth=D(6)*(1-s**count)-D(6)*k*q*(q**count-s**count)/(q-s);expected.append(smooth)
 assert all(good(v[0],ref,True)for v,ref in zip(out,expected));checks.append({'case':'Hilbert_zeroinput_closed_period_response','count':len(expected),'pass':True})
 # NativeC and math coefficient functions are not the same libm implementation.
 assert abs(atan(D(1))-PI/4)<D('1e-75');assert abs(sin(PI/6)-D('.5'))<D('1e-75');assert abs(cos(PI/3)-D('.5'))<D('1e-75');checks.append({'case':'Decimal_trigonometric_known_angles','pass':True})
# Multioutput alignment on affine input: both defaultEMA MACD and defaultSMA MACDEXT have 7/7/0.
for sid in ['TALIB::MACD','TALIB::MACDEXT']:
 x=[float(i+1)for i in range(140)];beg,out=call(sid,x);assert beg==33
 assert all(abs(v[0]-7.)<1e-10 and abs(v[1]-7.)<1e-10 and abs(v[2])<1e-10 for v in out);checks.append({'source_id':sid,'case':'manual_affine_7_7_0','outputs':len(out),'pass':True})
# First full vector for bands, envelope, width, percentB uses manually specified [1..20].
x=[float(i+1)for i in range(20)];mu=Decimal('10.5');sigma=Decimal('33.25').sqrt()
manual={'TALIB::BBANDS':[mu+2*sigma,mu,mu-2*sigma],'TALIB::MAENV':[mu*Decimal('1.1'),mu,mu*Decimal('.9')],'TALIB::BBW':[4*sigma/mu*100],'TALIB::PERCENTB':[(Decimal(20)-(mu-2*sigma))/(4*sigma)]}
for sid,expected in manual.items():
 _,vals=call(sid,x);assert all(good(v,q)for v,q in zip(vals[-1],expected));checks.append({'source_id':sid,'case':'manual_sequence1to20','expected':list(map(str,expected)),'pass':True})
# Known FOSC long tiny-unit running error stays in native lane; stableproject is separate.
c=C['TALIB::FOSC'];x=[1e-18*(20.+i%7)for i in range(100)];beg,out=call('TALIB::FOSC',x);_,maths=series('fosc',x,c['parameters'],c['lookback'],c['kind'])
for i,(native,ref)in enumerate(zip(out,maths),beg):
 q=exact(x[:i+1],5);project=compute(x[:i+1],5)
 with localcontext()as ctx:
  ctx.prec=90;dec=Decimal(q.numerator)/q.denominator;assert good(project,dec)
 if not good(native[0],ref[0]):limits.append({'ordinal':i,'native':native[0],'math80':str(ref[0]),'project':project,'exactFraction':str(q),'native_pass':False,'project_pass':True})
assert len(limits)==9
for label,x in [('affine',[float(i+1)for i in range(10)]),('high_offset',[1e16+(i%7)*2 for i in range(20)]),('flat',[20.]*6)]:
 q=exact(x,5);project=compute(x,5);ref=series('fosc',x,c['parameters'],c['lookback'],c['kind'])[1][-1][0];assert good(project,ref);checks.append({'case':'FOSC_project_'+label,'project':project,'Fraction':str(q),'pass':True})
(H/'manual_component_tests.json').write_text(json.dumps({'status':'PASS_MANUAL_MATH_AND_SOURCE_SHAPES','checks':checks,'count':len(checks),'source_data_reads':0,'FOSC_stable_project_version':VERSION,'original_native_limits':limits,'source_issue_closed':False},ensure_ascii=False,indent=2)+'\n');print('manualchecks',len(checks),'FOSC nativefails retained',len(limits))
