import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
import json,hashlib,os,resource,time,math,collections
import pyarrow as pa
import pyarrow.parquet as pq
from native import C,call
from oracle import series
from stable_project import call_project,VERSIONS
from test_math import equal
from consumer import stage5_guards,status
H=Path(__file__).resolve().parent;load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(H/'READY.json')['core_files'].items():assert(H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n
 for b in load(H/'input_manifest.json')['source_code_bindings']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
def enc(x):return x if x is None or math.isfinite(x)else str(x)
def textv(x):return str(x)

def main():
 ready();assert not(H/'run_started.json').exists(),'no blindrerun';c=load(H/'contract.json');start=time.monotonic();u0=resource.getrusage(resource.RUSAGE_SELF);log=open(H/'run.log','x',buffering=1)
 def say(j):s=json.dumps(j,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc),'READY_sha256':sha(H/'READY.json'),'typed_raw_source_reads':0});say({'stage':'START','pid':os.getpid(),'functions':48,'state33_andfinite15':True});put('runtime_guard_receipts.json',stage5_guards());b=c['input'];p=Path(b['path']);before=p.stat();payload=p.read_bytes();read_bytes=len(payload);assert len(payload)==b['bytes']and hashlib.sha256(payload).hexdigest()==b['sha256'];pa.set_cpu_count(2);cols=['session_date','native_security_id','open','high','low','close','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal'];tab=pq.read_table(pa.BufferReader(payload),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and set(r['native_security_id']for r in rows)==set(c['fixed_IDs']);say({'stage':'CACHE_DECODED','rows':len(rows),'payload_bytes':len(payload),'arrow_bytes':tab.nbytes})
 out=[];hist=[];limits=[];project_limits=[];windows={};deps=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date']);assert len(seq)==5789 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for sid,d in C.items():
   cfg=[(v['version'],[r for r in seq if str(r['session_date'])[:10]>=v['start']])for v in c['state_starts']]if d['kind']=='STRICT_PREFIX_STATE'else[('SOURCE_EXACT_FINITE_WINDOW_v1',seq[-d['container_bars']:])]
   for version,w in cfg:
    if '20180102'in version:assert len(w)==756
    state=status(d,w);native=oracle=project=None;cmp={};sourcefails=projectfails=0;pv=VERSIONS.get(d['name'])
    if state=='VALID':
     columns={f:[r[f]for r in w]for f in d['fields']};begin,a=call(sid,columns);ob,q=series(d['name'],columns,d['parameters'],d['lookback'],d['kind']);assert begin==ob==d['lookback']and len(a)==len(q);proj=call_project(sid,columns);pp=proj[1]if proj else None
     if proj:assert proj[0]==begin and len(pp)==len(a)
     for i,(v,r)in enumerate(zip(a,q),begin):
      spass=[equal(vv,qq,t)for vv,qq,t in zip(v,r,d['output_types'])];pvals=pp[i-begin]if pp is not None else None;ppass=[equal(vv,qq,t)for vv,qq,t in zip(pvals,r,d['output_types'])]if pvals is not None else None
      hist.append({'source_id':sid,'native_security_id':pid,'execution_version':version,'input_ordinal':i,'native':list(map(textv,v)),'reference80':list(map(str,r)),'project':None if pvals is None else list(map(textv,pvals)),'native_math_pass':spass,'project_math_pass':ppass})
      for j,ok in enumerate(spass):
       if not ok:sourcefails+=1;limits.append({'source_id':sid,'native_security_id':pid,'execution_version':version,'input_ordinal':i,'output':d['outputs'][j],'native':enc(v[j]),'reference80':str(r[j])})
      if ppass:
       for j,ok in enumerate(ppass):
        if not ok:projectfails+=1;project_limits.append({'source_id':sid,'native_security_id':pid,'execution_version':version,'input_ordinal':i,'output':d['outputs'][j],'project':enc(pvals[j]),'reference80':str(r[j])})
     native=list(map(enc,a[-1]));oracle=list(map(str,q[-1]));project=list(map(enc,pp[-1]))if pp is not None else None;cmp={'native_endpoint_pass':all(equal(v,r,t)for v,r,t in zip(a[-1],q[-1],d['output_types'])),'native_history_failed_scalars':sourcefails,'native_vectors':len(a),'native_scalars':sum(map(len,a)),'project_endpoint_pass':all(equal(v,r,t)for v,r,t in zip(pp[-1],q[-1],d['output_types']))if pp is not None else None,'project_history_failed_scalars':projectfails};state='VALID'if sourcefails==0 else'ENDPOINT_PASS_WITH_NATIVE_HISTORY_LIMITS'if cmp['native_endpoint_pass']else'SOURCE_ENDPOINT_MATH_LIMIT'
    key=(pid,str(w[0]['session_date'])[:10],c['endpoint']);windows.setdefault(key,{'native_security_id':pid,'start':key[1],'end':key[2],'rows':[{k:r[k]for k in cols if k!='native_security_id'}for r in w]});deps.append({'source_id':sid,'native_security_id':pid,'execution_version':version,'dependency_key':list(key),'consumed_fields':d['fields'],'display_shifts_only':d.get('display_shift')})
    out.append({'source_id':sid,'source_version':d['source_version'],'execution_version':version,'native_security_id':pid,'parameters':d['parameters'],'outputs':d['outputs'],'output_types':d['output_types'],'output_units':d['output_units'],'value_status':state,'native_raw':native,'reference80':oracle,'project_version':pv,'project_raw':project,'comparison':cmp,'container_bars':len(w),'lookback':d['lookback'],'input_start':str(w[0]['session_date'])[:10],'endpoint':c['endpoint'],'input_hash':b['sha256'],'max_dependency_assumed_available':max((r['assumed_available_at']for r in w if r['assumed_available_at']is not None),default=None),'published_at':None,'available_at':None,'score_at':c['score_at'],'display_shift_bars':d['display_shift'],'display_shift_not_applied_to_availability':True,'directions':None,'scores':None,'future_labels':None});say({'stage':'CASE_COMPLETE','source_id':sid,'id':pid,'version':version,'status':state,'native':native,'project':project,'source_failed_scalars':sourcefails,'project_failed_scalars':projectfails})
 # Store historical vectors compactly; strings preserve C integer-vs-float literal records.
 schema=pa.schema([('source_id',pa.string()),('native_security_id',pa.int64()),('execution_version',pa.string()),('input_ordinal',pa.int32()),('native',pa.list_(pa.string())),('reference80',pa.list_(pa.string())),('project',pa.list_(pa.string())),('native_math_pass',pa.list_(pa.bool_())),('project_math_pass',pa.list_(pa.bool_()))]);ht=pa.Table.from_pylist(hist,schema=schema);pq.write_table(ht,H/'real_history.parquet',compression='zstd',row_group_size=8192);put('raw_results.json',out);put('real_native_math_limits.json',limits);put('real_project_math_limits.json',project_limits);put('dependency_windows.json',{'windows':list(windows.values()),'cases':deps,'input_packet_sha256':b['sha256']});ready();after_payload=p.read_bytes();read_bytes+=len(after_payload);after=p.stat();assert hashlib.sha256(after_payload).hexdigest()==b['sha256']and(before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns);u=resource.getrusage(resource.RUSAGE_SELF);counts=dict(collections.Counter(r['value_status']for r in out));assert u.ru_maxrss<1024**3 and tab.nbytes<16*1024**2 and len(rows)<=18300
 result={'status':'EXECUTOR48_FIXEDCASE_COMPLETE_WITH_LOCAL_SOURCE_LIMITS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'function_IDs':48,'case_count':len(out),'counts':counts,'native_history_vectors':len(hist),'native_history_scalars':sum(len(r['native'])for r in hist),'native_failed_scalars':len(limits),'project_failed_scalars':len(project_limits),'project_versions':len(c['stable_project_versions']),'elapsed_seconds':time.monotonic()-start,'max_rss_bytes_Darwin':u.ru_maxrss,'OS_input_block_operations_delta':u.ru_inblock-u0.ru_inblock,'OS_output_block_operations_delta':u.ru_oublock-u0.ru_oublock,'observed_cache_read_bytes':read_bytes,'cache_payload_decode_count':1,'cache_payload_bytes':len(payload),'arrow_decoded_bytes':tab.nbytes,'arrow_threads':pa.cpu_count(),'original_typed_raw_zip_body_reads':0,'original_source_data_rows_read':0,'source_metadata_before_after_unchanged':True,'history_parquet_rows':ht.num_rows,'full_source_families_complete':0,'controller_signoff':None};put('run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
