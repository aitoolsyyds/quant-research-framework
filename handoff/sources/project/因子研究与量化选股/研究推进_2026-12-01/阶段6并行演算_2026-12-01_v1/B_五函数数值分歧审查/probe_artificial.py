"""Bounded synthetic-only review probes; never import production runners."""
from pathlib import Path
import sys,json,math,hashlib,importlib.util
from decimal import Decimal,localcontext
from fractions import Fraction
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;A=H.parent/'A_剩余18与非close接口_v6'
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
n=load('B_review_native',A/'native.py');o=load('B_review_math',A/'oracle.py')
def main():
 result={'scope':'only artificial input, no real records/body','numeric_tolerance_changed':False}
 # Exact finite-ramp seed and recurrence proof, independent of oracle.
 proofs=[]
 for slope,base in [(1,1),(-1,200)]:
  xx=[Fraction(base+slope*t)for t in range(180)]
  slow=sum(xx[:50])/50;fast=sum(xx[27:50])/23;mac=[fast-slow]
  for t in range(50,180):
   fast+=Fraction(2,24)*(xx[t]-fast);slow+=Fraction(2,51)*(xx[t]-slow);mac.append(fast-slow)
  assert len(set(mac))==1 and mac[0]==Fraction(27,2)*slope
  b,vals=n.call('TALIB::STC',list(map(float,xx)))
  proofs.append({'slope':slope,'constant_exact_MACD':str(mac[0]),'first_MACD_ordinal':49,'source_STC_begin':b,'exact_algorithm_extended_zero_range_result':'0 at every output: frac1/frac2 initialized0 and hold prior ifrange0','native_selected':[{'ordinal':t,'value':vals[t-b][0]}for t in [67,122,134,179]],'first_native_nonzero':next((b+i for i,v in enumerate(vals)if v[0]!=0),None)})
 result['STC_ramp_exact_proof']=proofs
 # Same mathematical zero projection; Decimal residual direction varies.
 dft=[]
 for prec in [40,60,80]:
  with localcontext()as c:
   c.prec=prec;N=20;re=sum((o.sin(Decimal(j)*2*o.PI/N)*7 for j in range(N)),Decimal(0));im=sum((o.cos(Decimal(j)*2*o.PI/N)*7 for j in range(N)),Decimal(0))
   angle=o.atan(re/im)*180/o.PI if im else None
   dft.append({'precision':prec,'N':N,'mathematical_exact_re_im':['0','0'],'computed_re':str(re),'computed_im':str(im),'residual_only_atan_degrees':str(angle),'norm':str((re*re+im*im).sqrt())})
 result['flat_DFT_precision_residue']=dft
 phase=[]
 for prec in [40,60,80]:
  o.hilbert_context.cache_clear();o.phase_context.cache_clear()
  with localcontext()as c:
   c.prec=prec;arr=o.phase_context(tuple([Decimal(7)]*180));row=next(v for v in arr if v[0]==63)
   phase.append({'precision':prec,'ordinal':63,'phase':str(row[2]),'sine':str(row[3]),'trendmode':str(row[5])})
 result['same_frozen_oracle_flat_precision_sensitivity']=phase
 native=[]
 fixtures={'flat':[7.]*180,'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)]}
 for sid in ['TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE','TALIB::MAMA']:
  for f,x in fixtures.items():
   b,arr=n.call(sid,x);idx=63 if b==63 else 32
   native.append({'function':sid,'fixture':f,'begin':b,'ordinal':idx,'raw':arr[idx-b],'tail':arr[-1]})
 result['native_synthetic_selected']=native
 # Equal real-expression FIRs, unequal floating evaluation; no new production implementation.
 x=fixtures['high_offset'];a=.0962;b=.5769;rows=[]
 for t in range(6,len(x)):
  native=(-a*x[t-6]+a*x[t])-b*x[t-4]+b*x[t-2]
  stable=a*(x[t]-x[t-6])+b*(x[t-2]-x[t-4])
  exact=Fraction.from_float(a)*(Fraction.from_float(x[t])-Fraction.from_float(x[t-6]))+Fraction.from_float(b)*(Fraction.from_float(x[t-2])-Fraction.from_float(x[t-4]))
  err=abs(Fraction.from_float(native)-exact)
  if err:
   rows.append({'ordinal':t,'source_order':native,'paired_difference_order':stable,'exact_binary64_coefficient_expression':str(exact),'absolute_error_source_order':float(err)})
 result['FIR_operation_order_cancellation']={'cases':len(rows),'first':rows[:4],'max_absolute_error':max(r['absolute_error_source_order']for r in rows),'full_MAMA_error_attribution':'not proved by local FIR alone; phase thresholds andstartup state matter'}
 result['limits']=['precision40/60/80 changes only artificial evaluation context, not frozen tolerance/source','oracle PI is precomputed90digits; sin termination1e-88; not arbitraryprecision convergence certification','source wrapper/dylib frozen private code; no official release ABI claim','no MAMA/highoffset stable replacement adopted']
 (H/'artificial_probe_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'status':'SYNTHETIC_PROBES_COMPLETE','ramp_cases':2,'DFT_precision_cases':3,'flat_full_oracle_cases':3,'native_selected_cases':len(result['native_synthetic_selected']),'financial_rows':0}))
if __name__=='__main__':main()

