import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,time,os,resource,csv,ctypes,importlib.util
from fractions import Fraction as F
from datetime import datetime,timezone
from dataclasses import asdict
import pyarrow as pa
import pyarrow.parquet as pq
from phase_domain import certify,phi,VERSION
from independent_oracle import zero,cyclotomic
H=Path(__file__).resolve().parent;P=H.parent;R=P.parents[1];A=P/'A_剩余18与非close接口_v6';C=P/'C_五技术数值状态诊断_v1'
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
 c=json.loads((H/'contract.json').read_text());rd=json.loads((H/'READY.json').read_text())
 for b in c['input_pins']+rd['core_files']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'PID':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc)});say({'stage':'START','PID':os.getpid(),'version':VERSION})
 tests=[]
 for n in range(2,51):
  independent=cyclotomic(n);assert list(phi(n))==[int(independent.get(j,0))for j in range(max(independent)+1)]
  vectors=[('constant',[7.]*n,True),('delta',[1.]+[0.]*(n-1),False),('zero',[0.]*n,True)]
  if n%2==0:vectors.append(('period2',[float(j%2)for j in range(n)],n>2))
  for label,w,expected in vectors:
   got=certify(w,n);assert got['zero_exact']==expected==zero(tuple(w),n);tests.append({'N':n,'kind':label,'zero_exact':expected})
 for w,n,expected in [([1.,2.],3,'INCOMPLETE_EXACT_WINDOW'),([1.,None],2,'UNKNOWN_NONFINITE_WINDOW'),([1.,float('nan')],2,'UNKNOWN_NONFINITE_WINDOW'),([1.,1.],True,'UNKNOWN_OR_OUT_OF_SCOPE_N')]:assert certify(w,n)['status']==expected
 put('artificial_cyclotomic_tests.json',{'exact_cases':tests,'input_rejections':4,'construction':'Production recursive integer Phi divisors versus independent Moebius product sparse Fraction construction'})
 # Reuse actual frozen artificial source traces, not oracle-chosen adaptive N.
 artifacts=[]
 for sid in c['source_ids']:
  name=sid.split('::')[1]
  for fixture in ['flat','ramp','alternating','high_offset','gapless_jump']:
   src=C/(name+'_'+fixture+'_trace.csv');rows=list(csv.DictReader(src.open()));history={int(r['ordinal']):float(r['sm'])for r in rows};out=[]
   for r in rows:
    t=int(r['ordinal']);n=int(float(r['N']))
    if t<63:continue
    w=[history[t-j]if t-j>=37 else 0. for j in range(n)];cert=certify(w,n);assert cert['zero_exact']==zero(tuple(w),n)
    override=None
    if name=='HT_TRENDMODE':
     tl=F(float(r['trendline']));sm=F(float(r['sm']));exact_override=bool(tl and abs((sm-tl)/tl)>=F(.015));native_override=bool(float(r['override']));override={'exact_given_native_state':exact_override,'native_rounded_predicate':native_override,'source_mode':int(float(r['mode'])),'not_a_full_recursive_certificate':True}
    out.append({'ordinal':t,'native_N':n,'certificate':cert,'override':override})
   artifacts.append({'source_id':sid,'fixture':fixture,'rows':out,'exact_zero':sum(r['certificate']['zero_exact']for r in out)});say({'stage':'ARTIFICIAL_TRACE_COMPLETE','source_id':sid,'fixture':fixture,'zero':artifacts[-1]['exact_zero']})
 put('artificial_actual_N_domain.json',artifacts)
 # Original Stage5 role guards precede the only small real packet decode.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));reader=load('v14_stage5',sd/'reader.py').Stage5Reader();ident=reader.guard_identity();guards=[]
 for sid in c['source_ids']:
  d=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=c['stage5_approval']);assert d.allowed;guards.append(asdict(d))
 put('runtime_guards.json',{'before_decode':True,'decisions':guards});say({'stage':'GUARDS_ALLOWED_BEFORE_DECODE'})
 pa.set_cpu_count(2);raw=Path(c['input']['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==c['input']['sha256'];table=pq.read_table(pa.BufferReader(raw),columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']);data=table.to_pylist();assert len(data)==17367
 nmod=load('v14_native',A/'native.py');original=nmod.LIB;trace=ctypes.CDLL(str(C/'trace.dylib'));trace.c_trace_data.argtypes=[ctypes.c_int];trace.c_trace_data.restype=ctypes.POINTER(ctypes.c_double);gate=load('v14_input_check',P/'A_复合时序与Hilbert组件_v5/input_checks.py');score=datetime.fromisoformat(c['score_at']);results=[];records=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in data if r['native_security_id']==pid),key=lambda r:r['session_date'])
  for sid in c['source_ids']:
   fn={'TALIB::HT_DCPHASE':1,'TALIB::HT_SINE':2,'TALIB::HT_TRENDMODE':3}[sid]
   for start in c['state_starts']:
    w=[r for r in seq if str(r['session_date'])[:10]>=start['start']];state=gate.status(c['functions'][sid],w,score);rec={'source_id':sid,'native_security_id':pid,'seed_version':start['version'],'state':state,'rows':len(w),'component_version':VERSION,'full_phase_or_trend_project_raw':None,'actual_published_available':None,'score_at':c['score_at']}
    if state=='VALID':
     x=[r['close']for r in w];nmod.LIB=original;b,source=nmod.call(sid,x);trace.c_reset();nmod.LIB=trace;b2,check=nmod.call(sid,x);nmod.LIB=original;assert b==b2==63 and source==check;ptr=trace.c_trace_data(fn);history={}
     count=0;zeros=0
     for t in range(37,len(x)):
      values=[ptr[t*20+j]for j in range(20)];assert values[19]==1;history[t]=values[0]
      if t<63:continue
      N=int(values[6]);window=[history[t-j]if t-j>=37 else 0. for j in range(N)];cert=certify(window,N);assert cert['zero_exact']==zero(tuple(window),N);zeros+=cert['zero_exact'];count+=1
      override=None
      if sid=='TALIB::HT_TRENDMODE':
       sm,tl=F(values[0]),F(values[14]);predicate=bool(tl and abs((sm-tl)/tl)>=F(.015));override={'native_rounded_predicate':bool(values[15]),'exact_predicate_given_native_states':predicate,'original_mode':int(values[12]),'phase_invalid_does_not_force_null_or_zero':True,'full_nonphase_history_certified':False}
      records.append({'source_id':sid,'native_security_id':pid,'seed_version':start['version'],'input_ordinal':t,'date':w[t]['session_date'],'original_native_raw':source[t-63],'source_ordinal':w[t]['parquet_physical_ordinal'],'actual_N':N,'smoothed_window_newest_first':window,'known_zero_initialized_slots':[t-j for j in range(N)if t-j<37],'domain':cert,'trend_override':override,'assumed_available_at':w[t]['assumed_available_at'],'published_at':None,'available_at':None})
     rec.update(state='VALID_SOURCE_STATE_DOMAIN_COMPONENT_ONLY',history_outputs=count,exact_zero_windows=zeros,source_trace_all_native_outputs_bit_equal=True)
    results.append(rec);say({'stage':'REAL_CASE_COMPLETE',**rec})
 put('real_domain_cases.json',results);put('real_actual_N_windows.json',records)
 for p in c['input_pins']:assert sha(p['path'])==p['sha256']
 usage=resource.getrusage(resource.RUSAGE_SELF);assert usage.ru_maxrss<1024**3
 out={'actual_exit':0,'PID':os.getpid(),'real_cases':len(results),'valid_real_component_cases':sum(r['state']=='VALID_SOURCE_STATE_DOMAIN_COMPONENT_ONLY'for r in results),'missing_prefix_cases':sum(r['state']=='MISSING_REQUIRED_PREFIX'for r in results),'real_window_certificates':len(records),'real_exact_zero_windows':sum(r['domain']['zero_exact']for r in records),'artificial_trace_output_windows':sum(len(r['rows'])for r in artifacts),'artificial_trace_exact_zero_windows':sum(r['exact_zero']for r in artifacts),'source_and_quote_body_reads':0,'accepted_cache_decodes':1,'cache_bytes':len(raw),'elapsed_seconds':time.monotonic()-t0,'RSS_Darwin_bytes':usage.ru_maxrss,'full_HT_numeric_certification':False,'formal_count_added':0,'controller_signoff':None};put('run_result.json',out);say({'stage':'COMPLETE',**out});log.close()
if __name__=='__main__':main()
