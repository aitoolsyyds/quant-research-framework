"""Artificial-only native state and exact primitive diagnostics. No market inputs."""
from pathlib import Path
import ctypes,csv,hashlib,importlib.util,json,math,sys
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
H=Path(__file__).resolve().parent;A=H.parent/'A_剩余18与非close接口_v6'
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
n=load('c_native_diag',A/'native.py');o=load('c_frozen_oracle_diag',A/'oracle.py');rawlib=n.LIB;lib=ctypes.CDLL(str(H/'trace.dylib'));lib.c_trace_data.argtypes=[ctypes.c_int];lib.c_trace_data.restype=ctypes.POINTER(ctypes.c_double)
fixtures={'alternating':[10.+(2. if i%2 else-1.)for i in range(150)],'flat':[7.]*180,'ramp':[float(i+1)for i in range(180)],'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)]}
fields=['sm','detr','q1','i1','period','sp','N','re','im','phase','sine','lead','mode','days','trendline','override','alpha','mama','fama','present']
traces={};checks=[];zero=[];mama=[]
for fn,sid in enumerate(['TALIB::MAMA','TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE']):
 for name,x in fixtures.items():
  n.LIB=rawlib;b,original=n.call(sid,x);lib.c_reset();n.LIB=lib;b2,got=n.call(sid,x);assert b==b2 and original==got
  ptr=lib.c_trace_data(fn);rows=[]
  for t in range(len(x)):
   v=[ptr[t*20+j]for j in range(20)]
   if v[-1]:rows.append(dict(ordinal=t,**dict(zip(fields,v))))
  traces[(sid,name)]=rows
  with (H/(sid.split('::')[1]+'_'+name+'_trace.csv')).open('w',newline='')as f:
   w=csv.DictWriter(f,fieldnames=['ordinal']+fields);w.writeheader();w.writerows(rows)
  checks.append(dict(function=sid,fixture=name,output_scalars=sum(map(len,got)),instrumented_all_outputs_bit_equal=True,begin=b))
  if fn:
   history={r['ordinal']:r['sm']for r in rows};counts={'output_rows':0,'actual_N_exact_zero_constant':0,'actual_N_exact_zero_period2_even':0,'trend_override_certifies_native_branch1':0,'phase_domainzero_without_override':0};witness=[]
   for r in rows:
    t=r['ordinal'];N=int(r['N']);win=[history.get(t-j,0.)for j in range(N)]
    if t<b:continue
    counts['output_rows']+=1
    constant=N>1 and len(set(win))==1
    alternating=N>2 and N%2==0 and all(v==win[j%2]for j,v in enumerate(win))
    if constant:counts['actual_N_exact_zero_constant']+=1
    elif alternating:counts['actual_N_exact_zero_period2_even']+=1
    if constant or alternating:
     if fn==3 and r['override']==1:
      assert r['mode']==1;counts['trend_override_certifies_native_branch1']+=1
     else:counts['phase_domainzero_without_override']+=1
     if len(witness)<3:witness.append(dict(ordinal=t,N=N,exact_zero_reason='constant'if constant else'period2_even',source_re=r['re'],source_im=r['im'],source_phase=r['phase'],source_mode=r['mode']if fn==3 else None,override=r['override']if fn==3 else None))
   zero.append(dict(function=sid,fixture=name,counts=counts,witnesses=witness,proof='sum of Nth roots unity=0 forconstant;period2 with evenN>2 alsozero; applies to exact rational values of ACTUAL source smoothed window and ACTUAL source N,not oracle N',not_a_full_state_validity_certificate=True))
  else:
   sm={r['ordinal']:r['sm']for r in rows};detr={r['ordinal']:r['detr']for r in rows};first={};maxerr=F(0);prevperiod=0.
   for r in rows:
    t=r['ordinal'];gain=.075*prevperiod+.54;prevperiod=r['period']
    exact=(F(.0962)*(F(sm.get(t,0))-F(sm.get(t-6,0)))+F(.5769)*(F(sm.get(t-2,0))-F(sm.get(t-4,0))))*F(gain)
    err=abs(F(r['detr'])-exact);maxerr=max(maxerr,err)
    assert r['i1']==detr.get(t-3,0.)
    if err and not first:first=dict(ordinal=t,native_detr=r['detr'],exact_given_native_inputs=str(exact),abs_error=float(err),gain=gain)
   mama.append(dict(fixture=name,first_local_FIR_rounding=first,max_local_FIR_abs_error=float(maxerr),I1_equals_exact_lag3=True,meaning='Exact rational local polynomial with binary64coefficient/input/gain; provesprimitive error,not entire recursive oracle winner'))
n.LIB=rawlib
# Instrument frozen Decimal direct-lag helper without changing A code; compare alpha branch paths.
text=(A/'oracle.py').read_text();start=text.index('def hilbert_context(');end=text.index('@lru_cache',start)
frag=text[start:end].replace('def hilbert_context(','def reference_trace(')
frag=frag.replace('out.append((t,sm[t],i1[t],q1[t],sp))','out.append((t,sm[t],i1[t],q1[t],sp,period,detr[t],gain))')
env=dict(o.__dict__);exec(compile(frag,'<instrumented frozen public oracle helper>','exec'),env)
branch=[]
for name,x in fixtures.items():
 with localcontext()as c:
  c.prec=80;states=env['reference_trace'](tuple(D(v)for v in x),12);prev=D(0);ref={}
  for t,sm,i,q,sp,period,detr,gain in states:
   phase=o.atan(q/i)*180/o.PI if i else D(0);delta=max(D(1),prev-phase);prev=phase;alpha=max(D(.05),D(.5)/delta)if delta>1 else D(.5)
   label='FAST'if alpha==D(.5)else'SLOW'if alpha==D(.05)else'INTERIOR';ref[t]=(alpha,label,phase)
  mism=[]
  for r in traces[('TALIB::MAMA',name)]:
   a,label,phase=ref[r['ordinal']];native_label='FAST'if r['alpha']==.5 else'SLOW'if r['alpha']==.05 else'INTERIOR'
   if native_label!=label:mism.append(dict(ordinal=r['ordinal'],native_alpha=r['alpha'],reference_alpha=str(a),native_branch=native_label,reference_branch=label,native_phase=r['phase'],reference_phase=str(phase),native_i1=r['i1'],native_q1=r['q1'],reference_i1=str(states[r['ordinal']-12][2]),reference_q1=str(states[r['ordinal']-12][3])))
  branch.append(dict(fixture=name,branch_disagreements=len(mism),first=mism[:4],target='Frozen reference trace only; no higherprecision winner inferred'))
# Exact independently inspectable STC recurrence target split. B analytic ramp proof reused.
def stc_exact(x,binary):
 def e(v,N):
  z=sum(v[:N])/N;out=[z];k=F(float(2/(N+1)))if binary else F(2,N+1);beta=F(float(1-2/(N+1)))if binary else 1-k
  for a in v[N:]:z=k*a+beta*z;out.append(z)
  return out
 fast=e(x[27:],23);slow=e(x,50);mac=[a-b for a,b in zip(fast,slow)]
 def stage(v):
  frac=z=F(0);out=[]
  for t in range(9,len(v)):
   win=v[t-9:t+1];lo=min(win);hi=max(win)
   if hi>lo:frac=100*(v[t]-lo)/(hi-lo)
   z=frac if t==9 else(z+frac)/2;out.append(z)
  return out
 return mac,stage(stage(mac))
stc=[]
for name,x in [('ramp',[float(i+1)for i in range(150)]),('high_offset',fixtures['high_offset'])]:
 xx=[F(v)for v in x];mi,yi=stc_exact(xx,False);mb,yb=stc_exact(xx,True);beg,yn=n.call('TALIB::STC',x)
 if name=='ramp':assert len(set(mi))==1 and mi[0]==F(27,2)and set(yi)=={F(0)}
 stc.append(dict(fixture=name,begin=beg,ideal_MACD_first_cycle_range=str(max(mi[:10])-min(mi[:10])),lifted_binaryconst_MACD_first_cycle_range=str(max(mb[:10])-min(mb[:10])),ideal_STC_first=str(yi[0]),binaryconst_exact_STC_first=str(yb[0]),native_STC_first=yn[0][0],native_first_nonzero=next((beg+i for i,v in enumerate(yn)if v[0]),None),native_vs_ideal_ordinary_tol_failed=sum(abs(F(v[0])-a)>F(1,10**12)+F(1,10**10)*abs(a)for v,a in zip(yn,yi)),meaning='Different mathematical targets: ideal rational unity coefficients vs exact real lift of two independently rounded constants; native additionally rounds each operation'))
# Independent source-vs-oracle crossing edge, reachability explicitly not claimed.
def crossing_mode(inclusive):
 prev_s=prev_l=0.;s=1.;lead=0.;days=10;sp=6.;trend=1
 crossing=(s>lead and(prev_s<=prev_l if inclusive else prev_s<prev_l))or(s<lead and(prev_s>=prev_l if inclusive else prev_s>prev_l))
 if crossing:days=0;trend=0
 days+=1
 if days<.5*sp:trend=0
 return dict(crossing=crossing,days=days,mode=trend)
edge=dict(source_inclusive=crossing_mode(True),oracle_strict=crossing_mode(False),phase_increment=0,trendline_override=False,kind='manual state fixture only; not a proven whole-price-path witness')
assert edge['source_inclusive']['mode']==0 and edge['oracle_strict']['mode']==1
result=dict(status='COMPLETE_ARTIFICIAL_STATE_DIAGNOSTICS_ONLY',native_trace_equivalence=checks,actual_source_DFT_domains=zero,MAMA_exact_local_primitives=mama,MAMA_frozen_oracle_branch_comparison=branch,STC_target_split=stc,HT_TRENDMODE_equality_boundary=edge,paid_rows_or_derived_real_sequences_read=0,source_or_parameter_edits=0)
(H/'diagnostic_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(dict(status='ARTIFICIAL_ONLY_COMPLETE',native_trace_cases=len(checks),all_bit_equal=True,source_DFT_rows=sum(r['counts']['output_rows']for r in zero),MAMA_alpha_branch_cases=[(r['fixture'],r['branch_disagreements'])for r in branch],STC=[(r['fixture'],r['native_vs_ideal_ordinary_tol_failed'])for r in stc]),ensure_ascii=False),flush=True)
