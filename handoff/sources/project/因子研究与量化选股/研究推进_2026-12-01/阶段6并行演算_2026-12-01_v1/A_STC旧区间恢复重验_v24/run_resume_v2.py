"""One accepted old interval file; no price/recurrence/native/oracle evaluation."""
from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction as F
import json,hashlib,sys,os,time,resource,importlib.util
sys.dont_write_bytecode=True
import pyarrow as pa
import pyarrow.parquet as pq
from recovery import supplemental_preflight,acquire
H=Path(__file__).resolve().parent
for _ref in json.loads((H/'READY_RESUME.json').read_text())['files']:
 _b=Path(_ref['path']).read_bytes();assert len(_b)==_ref['bytes']and hashlib.sha256(_b).hexdigest()==_ref['sha256']

def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def stat(p):
 s=p.stat();return dict(dev=s.st_dev,inode=s.st_ino,bytes=s.st_size,mtime_ns=s.st_mtime_ns)
def deep_size(x,seen=None):
 seen=set()if seen is None else seen
 if id(x)in seen:return 0
 seen.add(id(x));n=sys.getsizeof(x)
 if isinstance(x,dict):n+=sum(deep_size(k,seen)+deep_size(v,seen)for k,v in x.items())
 elif isinstance(x,(list,tuple)):n+=sum(deep_size(v,seen)for v in x)
 return n

def main():
 resume='--resume-owned-buffer'in sys.argv
 if (H/'started.json').exists()and not resume:raise ValueError('ALREADY_STARTED_NO_IMPLICIT_REPLAY')
 t0=time.monotonic();c,a,r,g,extra=supplemental_preflight();save('runtime_guard.json'if not resume else'latest_resume_guard.json',g);pa.set_cpu_count(1);pa.set_io_thread_count(1)
 p=Path(a['public_patch_manifest']['path']).parent/'interval_export.py';s=importlib.util.spec_from_file_location('_stc23_exact_export',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
 log=(H/'run.log').open('a'if resume else'x',buffering=1)
 def say(x):v=json.dumps(x);print(v,flush=True);log.write(v+'\n')
 save('started.json'if not resume else'started_resume_'+str(os.getpid())+'.json',dict(PID=os.getpid(),command=[sys.executable,'-u',str(H/'run.py')],at_utc=datetime.now(timezone.utc).isoformat(),before_payload_guard=True));say(dict(stage='GUARD_PASS',PID=os.getpid(),payload_files=1))
 parser_path=Path(extra['public_parser']['path']);ps=importlib.util.spec_from_file_location('_stc24_exact_token',parser_path);parser=importlib.util.module_from_spec(ps);ps.loader.exec_module(parser)
 ref=a['payloads'][0];raw,before,after,readstate=acquire(ref,extra,resume=resume)
 say(dict(stage='VERIFIED_BUFFER_COMMITTED_BEFORE_PARSE',cumulative_original_plus_copy_bytes=readstate['cumulative_source_plus_copy_reads'],new_original_reads=readstate['new_original_reads']))
 data=json.loads(raw);readbytes=len(raw);del raw
 assert len(data)==689;heap=deep_size(data);assert heap<=a['budgets']['estimated_active_JSON_bytes_cap'];say(dict(stage='SAME_BUFFER_SHA_DECODE_PASS',rows=len(data),bytes=readbytes,estimated_JSON_heap_bytes=heap))
 score=datetime.fromisoformat(a['fixed_valid_case']['clock']);rows=[];changes=[];last_date=None
 for n,x in enumerate(data,67):
  assert x['input_ordinal']==n and type(x['source_ordinal'])is int and x['source_ordinal']>=0
  day=x['date'];assert last_date is None or day>last_date;last_date=day;assert datetime.fromisoformat(x['assumed_available_at'])<=score
  box=x['enclosure'];assert box['scale_power2']==256;l,u=F(int(box['lo']),1<<256),F(int(box['hi']),1<<256);v=float((l+u)/2);err=max(abs(F(v)-l),abs(F(v)-u));assert v==x['project_raw']and err==parser.parse_exact_token(x['max_abs_error_bound']);assert err<=m.ATOL+m.RTOL*abs((l+u)/2)
  z=m.certify_interval(l,u);margin=[m.ATOL+m.RTOL*abs(e)-abs(F(v)-e)for e in [l,u]]
  row=dict(source_id='TALIB::STC',native_security_id=108939,input_ordinal=n,date=day,source_ordinal=x['source_ordinal'],assumed_available_at=x['assumed_available_at'],old_status='OLD_MIDPOINT_RULE_PASS',new_status=z['status'],old_raw=x['project_raw'],new_raw=z['raw'],lower_margin_exact=str(margin[0]),upper_margin_exact=str(margin[1]),lower_pass=margin[0]>=0,upper_pass=margin[1]>=0,enclosure_lo=box['lo'],enclosure_hi=box['hi'],scale_power2=256,input_file_sha256=ref['sha256']);rows.append(row)
  if z['status']!='CERTIFIED'or z['raw']!=x['project_raw']:changes.append(row)
  if len(rows)%128==0:say(dict(stage='CERTIFICATE_PROGRESS',checked=len(rows),downgrades=len(changes)))
 assert datetime.fromisoformat(rows[-1]['date']).date().isoformat()=='2020-12-31'and rows[-1]['input_ordinal']==755;assert before==after
 schema=pa.schema([('source_id',pa.string()),('native_security_id',pa.int64()),('input_ordinal',pa.int32()),('date',pa.string()),('source_ordinal',pa.int64()),('assumed_available_at',pa.string()),('old_status',pa.string()),('new_status',pa.string()),('old_raw',pa.float64()),('new_raw',pa.float64()),('lower_margin_exact',pa.string()),('upper_margin_exact',pa.string()),('lower_pass',pa.bool_()),('upper_pass',pa.bool_()),('enclosure_lo',pa.string()),('enclosure_hi',pa.string()),('scale_power2',pa.int16()),('input_file_sha256',pa.string())]);table=pa.Table.from_pylist(rows,schema=schema);pq.write_table(table,H/'certificate_comparison_TYPED.parquet',compression='zstd');save('certificate_changes.json',changes);save('read_ledger.json',dict(**ref,before=before,after=after,current_original_read_calls=0 if resume else 1,cumulative_original_read_calls=2,cumulative_original_bytes=1178316,owned_copy_reads=readstate['owned_copy_reads'],cumulative_source_plus_copy_bytes=readstate['cumulative_source_plus_copy_reads'],decodes=1,same_buffer_SHA_decode=True,verified_owned_copy_before_parse=True,ignored_columns=['independent_closedform_Decimal120','native_SOURCE_DOUBLE','native_vs_ideal_within_original_tolerance']))
 save('prefix_metadata_boundary.json',dict(missing_configurations=5,state='MISSING_REQUIRED_PREFIX',basis='controllerauthorizedscope+frozenrun_result aggregate',percase_result_redecoded=False,price_recomputed=False,second_raw_results_read=False))
 # Verify own newly written typed rows, not any second old input.
 check=pq.ParquetFile(H/'certificate_comparison_TYPED.parquet').read();assert check.num_rows==689;assert check.to_pylist()==rows;save('typed_readback.json',dict(rows=689,status='EXACT_TYPED_READBACK_PASS',schema=str(schema),old_payload_rereads=0))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<a['budgets']['RSS_bytes'];outputbytes=sum(p.stat().st_size for p in H.iterdir()if p.is_file());assert outputbytes<a['budgets']['output_bytes_cap']
 result=dict(status='LIMITED_OLD_STC_CERTIFICATE_RECHECK_COMPLETE_PENDING_CONTROLLER',actual_exit=0,PID=os.getpid(),elapsed_seconds=time.monotonic()-t0,RSS_Darwin_bytes=rss,estimated_active_JSON_bytes=heap,old_payload_bytes=readbytes,old_payload_reads=0 if resume else 1,old_payload_decodes=1,cumulative_original_source_reads=2,cumulative_original_source_bytes=1178316,owned_copy_reads=readstate['owned_copy_reads'],cumulative_source_plus_copy_bytes=readstate['cumulative_source_plus_copy_reads'],verified_copy_before_parse=True,certificate_rows=689,downgrades=len(changes),raw_changes=sum(x['old_raw']!=x['new_raw']for x in rows),typed_readback=True,missing_prefix_inherited=5,old_oracle_native_columns_used_as_answers=False,source_price_V16_table_reads=0,STC_recurrence_calls=0,coverage_increment=0,controller_signoff=None);save('run_result.json',result);say(dict(stage='COMPLETE',**result));log.close()
if __name__=='__main__':main()
