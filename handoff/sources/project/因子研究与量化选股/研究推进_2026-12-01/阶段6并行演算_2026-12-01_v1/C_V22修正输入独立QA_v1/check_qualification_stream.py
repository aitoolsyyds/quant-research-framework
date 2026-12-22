"""Reprove all qualification keys/flags via C-only IPC bounded batches."""
from pathlib import Path
import json,collections,resource,tracemalloc,os
import pyarrow as pa,pyarrow.ipc as ipc
H=Path(__file__).resolve().parent;tracemalloc.start();summary=collections.defaultdict(collections.Counter);keys=collections.defaultdict(set);rows=0;max_batch=0;arrow_peak=0
fields=['eligible','eligibility_unknown','venue_has_paired_history_events','unconditional_current_exchange_backfill','venue_evidence_basis','eligibility_reason','event_time_precision','membership_policy','type_policy','exchange_reconstructed','category_snapshot','life_start_evidence','venue_date_precision']
r=ipc.open_file(H/'checkpoints/qualification_reference.arrow')
for i in range(r.num_record_batches):
 batch=r.get_batch(i)
 # Even if an IPC batch is larger, convert only bounded slices to Python.
 for j in range(0,len(batch),4096):
  small=batch.slice(j,4096);max_batch=max(max_batch,len(small));arrow_peak=max(arrow_peak,pa.total_allocated_bytes())
  for x in small.to_pylist():
   m=int(x['score_month']);pid=int(x['permaticker']);assert pid not in keys[m]and x['security_id']=='SHARADAR:'+str(pid);keys[m].add(pid);rows+=1;summary[m]['rows']+=1
   for f in fields:summary[m][f+':'+str(x[f])]+=1
assert rows==378936 and len(keys)==18 and all(len(x)==21052 for x in keys.values())and all(x==next(iter(keys.values()))for x in keys.values())
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;pythonpeak=tracemalloc.get_traced_memory()[1];assert rss<=536870912 and pythonpeak+arrow_peak<=134217728
out=dict(status='PASS_C_CHECKPOINT_QUALIFICATION_STREAM_ONLY_ORIGINAL_RSS_ISSUE_RETAINED',rows=rows,months=18,keys_each=21052,all_namespace_sets_equal=True,all_conditional_flags_counted={str(k):dict(v)for k,v in summary.items()},max_python_batch=max_batch,peak_RSS_bytes=rss,active_python_peak_plus_Arrow_peak=pythonpeak+arrow_peak,PID=os.getpid(),D_payload_reads=0,source_original_reads=0)
(H/'qualification_stream_result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print('PASS_STREAM_378936',rss,'ACTIVE',pythonpeak+arrow_peak,'Dreads0',flush=True)
