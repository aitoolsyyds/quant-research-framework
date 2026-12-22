"""One authorized A25 fixed real group, existing cache only. Never invoked by smoke fixtures."""
import os
for key in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
from pathlib import Path
from datetime import datetime
import json,sys,time,resource,hashlib
from api import H,Registry,canonical
from new8_real_dispatch import preflight
from new8_real_input import Input
from new8_components import ht_components,monthly_components,fiscal_components,N,load
from worker_binding import current_worker
worker=current_worker('_B15_exact_real_row_worker');q=json.load(sys.stdin);start=time.monotonic();r=Registry(q['registry']);authority,groups,out=preflight(q['calls'],q['scope'],q['execution'],r);
if set(groups)!={q['group']}:raise ValueError('REAL_WORKER_EXACT_REQUESTED_GROUP')
out.mkdir(parents=True,exist_ok=True)
import pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
reader=Input(authority,out);group=q['group'];score=datetime.fromisoformat(q['scope']['signal_at']);routes=[]
manifest_hash=hashlib.sha256((H/'new8_exact_input_budget_proposal.json').read_bytes()).hexdigest()
for call in q['calls']:
 rt=r.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']});routes.append(dict(rt,_sid=call['source_id'],_source_version=call['source_version'],_input_manifest_sha256=manifest_hash))
rows=[];proofs=[];expected=set()
def emit(rt,security,value,state,unit,component,available,extra):
 cfg=dict(version=rt['engineering_version'],period='202012',score_at=q['scope']['signal_at'],availability_basis='APPROVED_ASSUMED_NATIVE_AND_SOURCE_MODEL_NOT_ACTUAL_PUBLICATION',availability_model_id='EXACT_A25_ACCEPTED_FIXED_CONTEXT')
 row=worker.row(rt,cfg,security,value,state,()if value is not None else(state,),available,component=component,unit=unit);rows.append(row);proofs.append(dict(source_id=rt['_sid'],route_id=rt['route_id'],security_id=security,component=component,evidence=extra))
if group=='HT_MAMA_SHARED_FULL_STATE_V19':
 source=reader.ht();c=json.loads((H/'new8_contracts'/(group+'.json')).read_text());checkfolder=N/'A_复合时序与Hilbert组件_v5';gate=load('_B15_original_fullprefix_input_gate',checkfolder/'input_checks.py');cache={}
 for rt in routes:
  entry=next(x for x in c['records']if x['source_id']==rt['_sid']);expected.update((rt['_sid'],rt['route_id'],'SHARADAR:'+str(pid),'202012',label)for pid in [107345,108317,108939]for label in entry['scope_profile']['outputs'])
 for pid in [107345,108317,108939]:
  seq=sorted([x for x in source if x['native_security_id']==pid],key=lambda x:x['session_date'])
  if len(seq)!=5789 or str(seq[-1]['session_date'])!='2020-12-31':raise ValueError('EXACT_ACCEPTED_HT_FIXED_DAILY_GRID')
  for rt in routes:
   sid=rt['_sid'];entry=next(x for x in c['records']if x['source_id']==sid);seed=rt['registered_seed_start'];window=[x for x in seq if str(x['session_date'])>=seed];lookback=entry['scope_profile']['source_lookback'];state=gate.status(dict(container_bars=lookback+1,kind='STRICT_PREFIX_STATE'),window,score);parts=[]
   if state=='VALID':
    if any(x['published_at']is not None or x['available_at']is not None for x in window):raise ValueError('ACTUAL_PUBLICATION_CLOCK_NOT_ASSERTED')
    if str(window[0]['session_date'])!=seed:raise ValueError('EXACT_REGISTERED_HT_SEED_START')
    key=(pid,seed);same_seed_ids=[x['_sid']for x in routes if x['registered_seed_start']==seed]
    if key not in cache:cache[key]=ht_components([x['close']for x in window],same_seed_ids)
    z=cache[key][sid];parts=z['components']
   labels=entry['scope_profile']['outputs'];at=max((x['assumed_available_at']for x in window if x['assumed_available_at']is not None),default=None)
   for j,label in enumerate(labels):
    part=parts[j]if parts else dict(raw=None,status=state);emit(rt,'SHARADAR:'+str(pid),part['raw'],part['status'],'USD_PER_FIXED_SNAPSHOT_SPLIT_SHARE'if sid=='TALIB::MAMA'else'degrees'if sid=='TALIB::HT_DCPHASE'else'dimensionless',label,at,dict(seed=seed,profile=rt['registered_prefix_profile'],certificate=part,raw_input_ordinals=[x['parquet_physical_ordinal']for x in window]))
elif group=='D26_SHARED_MONTHLY_TARGET_CONTEXT':
 source,targets=reader.monthly()
 for rt in routes:
  component=rt['_sid'].split(':')[-1];expected.update((rt['_sid'],rt['route_id'],'SHARADAR:'+str(pid),'202012',component)for pid in targets)
  if rt['_sid']=='OSAP:2026.10:FirmAge':expected.update((rt['_sid'],rt['route_id'],'SHARADAR:'+str(pid),'202012',component+'_diagnostic')for pid in [107345,108317,108939])
 z=monthly_components(source,targets,'2020-12',score)
 for rt in routes:
  sid=rt['_sid'];items=z[sid]
  if sid=='OSAP:2026.10:FirmAge':items=items+z['diagnostics_only']
  for item in items:
   diagnostic=item.get('output_scope')=='FIXED_DIAGNOSTIC_NOT_FAM_REFERENCE';component=sid.split(':')[-1]+('_diagnostic'if diagnostic else'');at=item.get('latest_input_assumed_available_at',item.get('assumed_available_at'));emit(rt,'SHARADAR:'+str(item['permaticker']),item['value'],item['status'],'vendor_observed_month_count'if sid.endswith(':FirmAge')else'dimensionless_native_price_index_momentum',component,at,item)
elif group=='D24_SHARED_NATIVE_COHORT_INDEX':
 index,pools,month_clock,notices,notice_clock,unresolved=reader.fiscal()
 for rt in routes:expected.update((rt['_sid'],rt['route_id'],sid,'202012',rt['_sid'].split(':')[-1])for sid in pools['202012'])
 z=fiscal_components(index,pools,month_clock,notices=notices,notice_clock=notice_clock,decision_at=q['scope']['signal_at'])
 for rt in routes:
  for item in z[rt['_sid']]:emit(rt,item['security_id'],item['value'],item['state'],'weightedordinalrank'if rt['_sid'].endswith('MeanRankRevGrowth')else'log-sales-growth perlogRDintensity slope',rt['_sid'].split(':')[-1],item['latest_input_available_at'],item)
else:raise ValueError('EXACT_A25_REAL_GROUP')
(out/'input_reads.json').write_text(json.dumps(dict(status='INPUT_READS_COMPLETE',files=reader.reads,bytes=reader.bytes),indent=2)+'\n')
keys=[(x['source_id'],x['evidence_ref'].removeprefix('unified:'),x['security_id'],x['period_id'],x['component_id'])for x in rows]
if len(keys)!=len(set(keys))or set(keys)!=expected:raise ValueError('REAL_NEW8_COMPLETE_KEYS')
RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if RSS>authority['budgets']['RSS_bytes']:raise MemoryError('ROOT_NEW8_RSS_BUDGET')
receipt=dict(status='REAL_A25_GROUP_CALCULATED_WAIT_C_ACCEPTANCE',group=group,PID=os.getpid(),rows=len(rows),keys=keys,reads=reader.reads,payload_file_bytes=reader.bytes,source_original_reads=0,raw_values_not_scores=True,worker_file=str(Path(__file__).resolve()),worker_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),elapsed_seconds=time.monotonic()-start,RSS_bytes=RSS,proofs=proofs,configured_Arrow_cpu=pa.cpu_count(),configured_Arrow_IO=pa.io_thread_count(),threadpool_info=__import__('threadpoolctl').threadpool_info())
part=out/'feature_rows.json';tmp=out/'feature_rows.json.tmp';tmp.write_text(json.dumps(rows,default=str,ensure_ascii=False,allow_nan=False)+'\n');tmp.replace(part);(out/'complete.json').write_text(json.dumps(dict(status='COMPLETE_FIXED_GROUP',feature_rows=dict(path=str(part),bytes=part.stat().st_size,sha256=hashlib.sha256(part.read_bytes()).hexdigest()),input_refs=reader.reads),ensure_ascii=False,indent=2)+'\n')
if sum(p.stat().st_size for p in out.rglob('*')if p.is_file())>authority['budgets']['output_bytes']:raise ValueError('REAL_NEW8_OUTPUT_BUDGET')
print(json.dumps(dict(rows=rows,receipt=receipt),default=str,ensure_ascii=False,allow_nan=False))
