import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,os,resource,time,math,importlib.util
import pyarrow as pa
import pyarrow.parquet as pq
from high52 import calculate,independent_pandas_fraction
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def verify():
 for n,b in load(H/'High52_READY.json')['core_files'].items():assert (H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n

def main():
 verify();assert not(H/'High52_run_started.json').exists(),'no repeateddecode';cfg=load(H/'High52_contract.json');start=time.monotonic();log=open(H/'High52_run.log','x',buffering=1);say=lambda j:(print(json.dumps(j,ensure_ascii=False,default=str),flush=True),log.write(json.dumps(j,ensure_ascii=False,default=str)+'\n'))
 put('High52_run_started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run_high52.py')],'at_utc':datetime.now(timezone.utc),'newsource_reads':0});S=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(S));sp=importlib.util.spec_from_file_location('runtimeH52guard',S/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();ident=reader.guard_identity();assert ident==cfg['stage5_identity'];assert sha(cfg['stage5_approval']['path'])==cfg['stage5_approval']['sha256'];decision=reader.read_for_use(cfg['source_id'],cfg['source_role'],purpose='stage6_numeric_validation',**ident,stage5_approval=cfg['stage5_approval'],binding=cfg['registered_binding']);assert decision.allowed
 from dataclasses import asdict
 put('High52_runtime_guard.json',{'decision':asdict(decision),'before_decode':True,'actualcache_route':cfg['cache_route_disclosure']});p=Path(cfg['packet']['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==cfg['packet']['bytes']and hashlib.sha256(payload).hexdigest()==cfg['packet']['sha256'];pa.set_cpu_count(2);cols=['native_security_id','session_date','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal'];t=pq.read_table(pa.BufferReader(payload),columns=cols);rows=t.to_pylist();assert len(rows)==17367 and t.nbytes<16*1024**2;say({'stage':'CACHE_DECODE','pid':os.getpid(),'rows':len(rows),'bytes':len(payload),'newsourcebody':0});score=datetime.fromisoformat(cfg['score_at']);out=[];deps=[]
 for pid in cfg['IDs']:
  w=[r for r in rows if r['native_security_id']==pid and '2020-01-01'<=str(r['session_date'])[:10]<=cfg['endpoint']];w.sort(key=lambda r:r['session_date']);assert len(w)>0;observed=[r for r in w if r['source_observation_present']];bad=[];records=[]
  for r in observed:
   key=str(r['session_date'])[:10];q=r['close'];clock=r['assumed_available_at'];reason=None
   if q is not None and(not math.isfinite(q)or q<=0):reason='INVALID_P'
   if r['field_issue_mask']is None or int(r['field_issue_mask'])&cfg['quality_mask']:reason='P_PURPOSE_MASK'
   if q is not None and(clock is None or clock.tzinfo is None or clock>score):reason='ASSUMED_TIME_UNAVAILABLE'
   if r['published_at']is not None or r['available_at']is not None:reason='UNEXPECTED_ACTUAL_TIME_CLAIM'
   assert r['parquet_physical_ordinal']is not None
   if reason:bad.append({'date':key,'reason':reason,'source_ordinal':r['parquet_physical_ordinal']})
   records.append({'date':key,'P':q,'source_ordinal':r['parquet_physical_ordinal'],'mask':r['field_issue_mask'],'assumed_available_at':clock,'published_at':None,'available_at':None})
  if bad:a={'status':'INPUT_PURPOSE_HOLD','raw':None};b=None
  else:
   a=calculate(records,'2020-12');b=independent_pandas_fraction(records,'2020-12');assert a['status']==b['status']
   if a['status']=='VALID':assert abs(a['raw']-b['raw'])<=1e-12+1e-10*abs(b['raw']) and 0<a['raw']<=1
   else:assert a['raw']is None and b['raw']is None
  out.append({'source_id':cfg['source_id'],'source_version':cfg['source_version'],'execution_version':cfg['execution_version'],'native_security_id':pid,'window':'2020-01..2020-12calendar','source_P_field':'stocks.close','P_subexpression_route_not_raw_prc':True,'apply_cfacpr':False,'status':a['status'],'raw':a['raw'],'producer_details':a,'independent_pandas_Fraction':b,'window_grid_rows':len(w),'source_observed_rows':len(observed),'bad_required_inputs':bad,'max_input_assumed_available':max((r['assumed_available_at']for r in observed if r['assumed_available_at']is not None),default=None),'score_at':cfg['score_at'],'published_at':None,'available_at':None,'direction':None,'score':None,'future_label':None,'source_dataset_equality':'originalCRSPperrowprices/factors notcompared; fixedsnapshotalreadyP numericalroute only'});deps.append({'native_security_id':pid,'rows':records,'grid_missing_rows_not_source_records':len(w)-len(observed)});say({'stage':'CASE','id':pid,'status':a['status'],'raw':a['raw'],'observed_rows':len(observed),'valid_max_months':a.get('valid_max_months')})
 verify();after=p.read_bytes();assert hashlib.sha256(after).hexdigest()==cfg['packet']['sha256']and(st.st_size,st.st_mtime_ns)==(p.stat().st_size,p.stat().st_mtime_ns);put('High52_raw_results.json',out);put('High52_input_lineage.json',{'packet':cfg['packet'],'columns':cols,'rows':deps});u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3;result={'actual_exit':0,'pid':os.getpid(),'cases':len(out),'valid':sum(r['status']=='VALID'for r in out),'new_original_source_reads':0,'cache_observed_filebytes_read':len(payload)+len(after),'cache_decode_count':1,'Arrow_bytes':t.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'actual_published_available':None,'full_source_family_complete':0,'controller_signoff':None};put('High52_run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
