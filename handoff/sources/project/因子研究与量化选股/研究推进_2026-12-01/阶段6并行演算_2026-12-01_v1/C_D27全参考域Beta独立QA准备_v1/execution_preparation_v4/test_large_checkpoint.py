"""Synthetic213789-row retained compact+details resource test, no real input."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,resource,time,sys,os,gc
from qa_runtime import put,Meter
P=Path(__file__).resolve().parent;R=P/'public_scale213789';R.mkdir(exist_ok=False);start=time.monotonic();baseRSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;phases=[];pins=[]
def sample(stage):
 r=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 if r>1073741824:raise RuntimeError('SYNTHETIC_RSS1GiB_EXCEEDED')
 phases.append(dict(stage=stage,seconds=time.monotonic()-start,peak_RSS_bytes=r));print(stage,r,round(time.monotonic()-start,3),flush=True)
N=213789;K=2590;q,rem=divmod(N,K);by={};ordinal=0
for native in range(1,K+1):
 rows=[]
 for j in range(q+(native<=rem)):
  mi=2020*12+11-j;year,month=divmod(mi,12);month+=1
  rows.append(dict(month=f'{year:04}-{month:02}',monthly_price_index_return_last_observed=float((j%100-50)/1000),monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=datetime(year,month,28,21,tzinfo=timezone.utc),v16_bucket=native%64,v16_file_ordinal=ordinal));ordinal+=1
 by[native]=rows
assert ordinal==N;sample('compact_materialized_7field_schema')
m=Meter(dict(payload=0,control=16777216,checkpoint=536870912,combined=553648128),R,[],R/'unused');m.output_storage_cap=536870912;m.authorized=True;sys.addaudithook(m.audit)
compact=dict(targets=list(by),by=by);cp=put(R/'monthly_compact.json',compact,m);pins.append(cp);sample('compact_stream_written')
raw=(R/'monthly_compact.json').read_bytes();assert hashlib.sha256(raw).hexdigest()==cp['sha256'];decoded=json.loads(raw);del raw;cells=0
for native,rows in by.items():
 for a,b in zip(rows,decoded['by'][str(native)]):
  assert len(a)==len(b)==7
  for k,v in a.items():assert b[k]==(str(v)if isinstance(v,datetime)else v);cells+=1
assert sum(len(v)for v in decoded['by'].values())==N;sample('single_disk_read_SHA_decode_all_1496523cells')
del decoded;gc.collect();sample('decoded_copy_released_original_compact_retained')
outputs=[]
for native,rows in by.items():
 details=[dict(month=r['month'],y_state='VALID',y_reason='VALID_CONSECUTIVE_MONTH_LAST_OBSERVED_PRICEINDEX_RETURN',x_state='VALID',x_reason='FINITE_DECIMAL_MATHEMATICAL_TAIL',locator=dict(bucket=r['v16_bucket'],file_ordinal=r['v16_file_ordinal']))for r in rows]
 outputs.append(dict(permaticker=native,source_id='OSAP:2026.10:BetaTailRisk',definition_version='ARTIFICIAL_SCALE_ONLY',month='2020-12',value=None,status='ARTIFICIAL_NOT_CALCULATED',window_details=details,actual_available_at=None,actual_published_at=None))
assert sum(len(r['window_details'])for r in outputs)==N;sample('all213789window_details_retained_with_compact')
pins.append(put(R/'Beta_all_targets.json',outputs,m));sample('all_targets_stream_written')
locators=[dict(key=f'daily_{i%64}_{i%10}',bucket=i%64,month=f'{1997+(i%277)//12:04}-{i%12+1:02}',row_group=i%277,rows=(i%1000)+1)for i in range(157569)];summary={f'MONTH_{i:03}':dict(locators=locators[i::277],classes=6200,rows=130000)for i in range(277)}
sample('157569locators_materialized_with_compact_and_details')
pins.append(put(R/'projection_summary.json',dict(months=summary),m))
for i,month in enumerate(summary):pins.append(put(R/('tail_'+month+'.json'),dict(month=month,locator_partitions=summary[month]['locators'],population_rows=130000),m))
sample('projection_plus277repeated_tail_locator_outputs_written')
for pin in pins:assert Path(pin['path']).stat().st_size==pin['bytes']
maxchunk=max(s['max_write_bytes']for s in m.json_streams);assert maxchunk<=65536
used=m.used.copy();m.active=False
result=dict(status='PASS_SYNTHETIC_FULL_SCALE_CHECKPOINT_WRITE_READ',PID=os.getpid(),rows=N,targets=K,fields_per_compact_row=7,read_compared_cells=cells,window_details=N,locators=157569,tail_outputs=277,baseline_RSS_bytes=baseRSS,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,incremental_highwater_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss-baseRSS,seconds=time.monotonic()-start,max_stream_write_bytes=maxchunk,phases=phases,IO=used,output_storage_bytes=sum(f.stat().st_size for f in R.iterdir()if f.is_file()),files=pins,synthetic_only=True,real_body_reads=0,limitation='Synthetic object shape/cardinality probe, not actual future full-run RSS certification; preserves both compact and details simultaneously')
(P/'large_checkpoint_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('COMPLETE_SCALE',result['output_storage_bytes'],result['peak_RSS_bytes'],used,flush=True)
