import sys
sys.dont_write_bytecode=True
from pathlib import Path
BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_剩余18与非close接口_v6');sys.path.append(str(BASE))
from datetime import datetime,timezone
from decimal import Decimal
from dataclasses import asdict
import json,hashlib,os,resource,time,math,importlib.util,collections
import pyarrow as pa
import pyarrow.parquet as pq
from native import C,call
from oracle import series
from test_math import equal
from prc_adapter import D as PD,check_request,row_status
H=Path(__file__).resolve().parent;R=BASE.parents[2];sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();load=lambda p:json.loads(Path(p).read_text())

def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(BASE/'READY.json')['core_files'].items():assert (BASE/n).stat().st_size==b['bytes']and sha(BASE/n)==b['sha256'],n
 for n,b in load(H/'READY.json')['core_files'].items():assert (H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n

def enc(x):return x if x is None or math.isfinite(x)else str(x)
def main():
 ready();assert not(H/'run_started.json').exists(),'no blind rerun';c=load(H/'contract.json');t0=time.monotonic();log=open(H/'run.log','x',buffering=1)
 def say(x):s=json.dumps(x,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha256':sha(H/'READY.json'),'new_source_body_reads':0});say({'stage':'START','pid':os.getpid(),'function_IDs':18})
 # Real current Stage5 identity and guards before packet decode. Narrow prc delta adds explicit role, never overrides oldguard.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('v6_runtime_stage5',sd/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();ident=reader.guard_identity();ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':PD['stage5_approval_sha256']};g=[]
 for sid in C:
  decision=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=ap);assert decision.allowed;g.append({'source_id':sid,'decision':asdict(decision)})
 req=dict(source_id=PD['source_id'],role=PD['role'],field=PD['field'],unit=PD['unit'],purpose=PD['purpose'],version=PD['version'],identity={'registry_sha256':ident['registry_sha256'],'stage5_approval_sha256':ap['sha256']},input_path=PD['input']['path']);g.append({'source_id':PD['source_id'],'decision':check_request(**req)});put('runtime_guard_receipts.json',g)
 for k in ['input','input_acceptance']:
  b=c[k];assert Path(b['path']).stat().st_size==b['bytes'] and sha(b['path'])==b['sha256']
 # One small immutable cache payload, Arrow column projection. No typed/rawsource I/O.
 pa.set_cpu_count(2);payload=Path(c['input']['path']).read_bytes();assert len(payload)==c['input']['bytes'] and hashlib.sha256(payload).hexdigest()==c['input']['sha256'];cols=['session_date','native_security_id','close','closeunadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal'];table=pq.read_table(pa.BufferReader(payload),columns=cols);assert table.num_rows==17367;rows=table.to_pylist();assert len(rows)==17367;score=datetime.fromisoformat(c['score_at'])
 sp=importlib.util.spec_from_file_location('accepted_prefix_checks_v5',BASE.parent/'A_复合时序与Hilbert组件_v5/input_checks.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);status=m.status
 out=[];history=[];limits=[];windows={};trace=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date']);assert len(seq)==5789 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for sid,d in C.items():
   configs=[(v['version'],[r for r in seq if str(r['session_date'])[:10]>=v['start']])for v in c['state_starts']]if d['kind']=='STRICT_PREFIX_STATE'else[('SOURCE_FINITE_DEFAULT_WINDOW_v1',seq[-d['container_bars']:])]
   for ver,w in configs:
    if '20180102'in ver:assert len(w)==756
    state=status(d,w,score);raw=ref=None;cmp={};nfail=0
    if state=='VALID':
     assert all(r['published_at']is None and r['available_at']is None for r in w);x=[r['close']for r in w];beg,a=call(sid,x);ob,b=series(d['name'],x,d['parameters'],d['lookback'],d['kind']);assert beg==ob==d['lookback']and len(a)==len(b)
     for i,(v,q)in enumerate(zip(a,b),beg):
      record={'source_id':sid,'native_security_id':pid,'execution_version':ver,'input_ordinal':i,'outputs':d['outputs'],'native':list(map(enc,v)),'oracle80':list(map(str,q))};history.append(record)
      for j,(vv,qq)in enumerate(zip(v,q)):
       if not equal(vv,qq,d['name']):limits.append({'source_id':sid,'native_security_id':pid,'execution_version':ver,'input_ordinal':i,'output':d['outputs'][j],'native':enc(vv),'oracle80':str(qq)});nfail+=1
     raw=list(map(enc,a[-1]));ref=list(map(str,b[-1]));endpoint_pass=all(equal(v,q,d['name'])for v,q in zip(a[-1],b[-1]));cmp={'native_endpoint_math_pass':endpoint_pass,'native_history_failure_scalars':nfail,'history_vectors':len(a),'history_scalars':sum(map(len,a))};state='VALID'if not nfail else'ENDPOINT_PASS_WITH_NATIVE_HISTORY_LIMITS'if endpoint_pass else'SOURCE_ENDPOINT_MATH_LIMIT'
    out.append({'source_id':sid,'source_version':d['source_version'],'execution_version':ver,'native_security_id':pid,'parameters':d['parameters'],'outputs':d['outputs'],'units':d['units'],'value_status':state,'native_raw':raw,'oracle80':ref,'comparison':cmp,'start':str(w[0]['session_date'])[:10],'endpoint':c['endpoint'],'container_rows':len(w),'lookback':d['lookback'],'max_dependency_assumed_available':max((r['assumed_available_at']for r in w if r['assumed_available_at']is not None),default=None),'published_at':None,'available_at':None,'score_at':c['score_at'],'input_sha256':c['input']['sha256'],'direction':None,'score':None,'label':None})
    key=(pid,str(w[0]['session_date'])[:10],c['endpoint']);windows.setdefault(key,{'key':list(key),'rows':[{k:r[k]for k in ['session_date','close','source_observation_present','field_issue_mask','assumed_available_at','parquet_physical_ordinal']}for r in w]});trace.append({'source_id':sid,'execution_version':ver,'dependency_key':list(key)});say({'stage':'CASE_COMPLETE','source_id':sid,'native':pid,'version':ver,'status':state,'raw':raw,'failed_scalars':nfail})
  r=seq[-1];state=row_status(r);raw=abs(r['closeunadj'])if state=='VALID'else None;ref=str(abs(Decimal.from_float(r['closeunadj'])))if state=='VALID'else None
  out.append({'source_id':'JKP153:prc','source_version':PD['source_version'],'execution_version':PD['version'],'native_security_id':pid,'parameters':{},'outputs':['abs(price_USD)'],'units':PD['unit'],'value_status':state,'native_raw':[raw]if raw is not None else None,'oracle80':[ref]if ref is not None else None,'comparison':{'exact_unary_abs':raw==r['closeunadj']}if raw is not None else{},'start':c['endpoint'],'endpoint':c['endpoint'],'container_rows':1,'lookback':0,'max_dependency_assumed_available':r['assumed_available_at'],'published_at':None,'available_at':None,'score_at':c['score_at'],'input_sha256':c['input']['sha256'],'field':'stocks.closeunadj','mask':832,'source_ordinal':r['parquet_physical_ordinal'],'direction':None,'score':None,'label':None});say({'stage':'CASE_COMPLETE','source_id':'JKP153:prc','native':pid,'status':state,'raw':raw})
 ready();assert sha(c['input']['path'])==c['input']['sha256'];put('raw_results.json',out);put('real_history.json',history);put('real_native_math_limits.json',limits);put('dependency_windows.json',{'windows':list(windows.values()),'cases':trace,'prc_endpoint_provenance':[{k:r[k]for k in cols}for r in rows if str(r['session_date'])[:10]==c['endpoint']]});counts=dict(collections.Counter(r['value_status']for r in out));usage=resource.getrusage(resource.RUSAGE_SELF);r={'status':'EXECUTOR_FIXEDCASE_COMPLETE_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'case_count':len(out),'source_IDs':18,'counts':counts,'history_vectors':len(history),'history_scalars':sum(len(r['native'])for r in history),'real_native_failed_scalars':len(limits),'max_rss_bytes_Darwin':usage.ru_maxrss,'elapsed_seconds':time.monotonic()-t0,'cache_payload_bytes':len(payload),'cache_decoded_arrow_bytes':table.nbytes,'cache_rows':len(rows),'arrow_cpu_threads':pa.cpu_count(),'source_typed_raw_zip_reads':0,'full_source_families_pass':0,'controller_signoff':None};assert usage.ru_maxrss<=1024**3;assert len(payload)<=16*1024**2 and table.nbytes<=16*1024**2;put('run_result.json',r);say({'stage':'COMPLETE',**r});log.close()
if __name__=='__main__':main()
