"""One buffer/open REAL run. No expected-result files, labels or provider fallback."""
from pathlib import Path
import os,sys,json,time,hashlib,resource,shutil,traceback,collections
import pyarrow as pa,pyarrow.parquet as pq
import bridge
H=Path(__file__).resolve().parent;P=bridge.PLAN;start=time.monotonic();RUN=H/'run_real1';RUN.mkdir(exist_ok=False);paid=[];open_events=[];writes=0
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  if p.is_relative_to(H.parent):open_events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def log(x):
 s=json.dumps(x,ensure_ascii=False,default=str);print(s,flush=True)
 with (RUN/'stdout.log').open('a') as f:f.write(s+'\n');f.flush()
def put(n,x):
 global writes
 b=(json.dumps(x,ensure_ascii=False,default=str,allow_nan=False,separators=(',',':'))+'\n').encode()
 if writes+len(b)>128*1024**2:raise RuntimeError('OUTPUT_CAP_BEFORE_WRITE')
 (RUN/n).write_bytes(b);writes+=len(b);return dict(path=str(RUN/n),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
try:
 log(dict(stage='START_REAL265',PID=os.getpid(),run_dir=str(RUN),paid_opens=0))
 if shutil.disk_usage(H).free<2*1024**3:raise RuntimeError('DISK_FREE_LT2GIB')
 ready=json.loads((H/'CODE_READY.json').read_text())
 for r in ready['code_pins']:
  b=Path(r['path']).read_bytes()
  if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise RuntimeError('ENTRY_BINDING_DRIFT')
 guards=json.loads((H/'source_role_preflight.json').read_text());assert guards['source_count']==265 and guards['allowed']==265
 rt=bridge.Runtime();entryrss=rss();log(dict(stage='PRE_BODY_GUARDS_COMPLETE',sources=265,RSS=entryrss))
 pin=P['packet'];p=Path(pin['path']);assert p.stat().st_size==pin['bytes']==286372
 # The only paid body open; same buffer used for SHA, Parquet metadata and decode.
 with p.open('rb') as f:raw=f.read(524289)
 paid.append(dict(path=str(p),bytes=len(raw),opens=1,sha256=hashlib.sha256(raw).hexdigest()))
 put('paid_IO.json',dict(reads=paid,total_bytes=len(raw),opens=1))
 if len(raw)!=286372 or hashlib.sha256(raw).hexdigest()!=pin['sha256']:raise RuntimeError('PACKET_BYTES_OR_SHA_DRIFT')
 table=pq.read_table(pa.BufferReader(raw),use_threads=True)
 if table.nbytes>16*1024**2 or table.num_rows!=17367:raise RuntimeError('ARROW_SCOPE_CAP')
 rows=table.to_pylist();ctx=rt.context(rows);arrowbytes=table.nbytes
 # Locator index preserves REAL source snapshot/file/physical ordinal and explicit missing slots.
 locator_fields=['origin','security_id','native_security_id','source_snapshot_id','source_file_id','parquet_physical_ordinal','source_row_group','source_row_offset','source_observation_present','native_key_state','field_issue_mask','assumed_available_at','published_at','available_at','availability_model_id']
 loc=put('input_locator_index.json',[dict(grid_ordinal=i,session_date=r['session_date'],**{f:r[f] for f in locator_fields}) for i,r in enumerate(rows)])
 put('input_validation.json',dict(rows=len(rows),observed=sum(r['source_observation_present'] for r in rows),native_key_states=dict(collections.Counter(str(r['native_key_state']) for r in rows)),source_snapshots=ctx.snapshots,Arrow_bytes=arrowbytes,all_origin_REAL=all(r['origin']=='REAL' for r in rows),all_actual_time_NULL=all(r['published_at'] is None and r['available_at'] is None for r in rows),native_ids=P['ids'],calendar_sessions=len(ctx.cal),locator_index=loc))
 del rows,table,raw
 log(dict(stage='DECODE_ONCE_COMPLETE',paid_bytes=286372,Arrow_bytes=arrowbytes,RSS=rss()))
 pins=[];states=collections.Counter();errors=[];expected_total=0;source_summary=[]
 for k,sid in enumerate(P['source_ids']):
  if time.monotonic()-start>600 or rss()>1024**3:raise RuntimeError('WALL_OR_RSS_CAP_CHECKPOINT_STOP')
  group=P['records'][sid]['group']
  if group=='S03':components=rt.rb['records'][sid]['outputs']
  else:
   core=rt.f if group=='S01' else rt.c.frozen;route=core.ROUTES[sid];components=route.get('outputs') or [sid]
  expected={(sid,p,P['period'],c) for p in ctx.ids for c in components};expected_total+=len(expected)
  try:
   with rt.r.isolated():out=rt.execute(sid,ctx)
   actual=[(r['source_id'],r['security_id'],r['period_id'],r['component_id']) for r in out]
   if len(actual)!=len(set(actual)) or set(actual)!=expected:raise ValueError('EXACT_COMPLETE_SOURCE_KEYSET')
   if any(r['origin']!='REAL' or r['test_only'] or r['source_id']!=sid for r in out):raise ValueError('REAL_PROVENANCE_EMISSION')
  except Exception as e:
   # Keep exact failed source keys and error. No fallback formula, source reopen or automatic replay.
   err=dict(source_id=sid,type=type(e).__name__,error=str(e),traceback=traceback.format_exc());errors.append(err);put(f'error_{k:03}.json',err)
   out=[dict(source_id=sid,security_id=p,native_security_id=int(p.split(':')[1]),period_id=P['period'],component_id=c,raw=None,status='HELD',reason_codes=['EXECUTION_ERROR:'+type(e).__name__+':'+str(e)],origin='REAL',test_only=False,signal_available_at=P['score'],source_version=P['records'][sid]['source_version'],project_version=P['records'][sid]['project_version'],route_id=P['records'][sid]['selected_route_id'],parameters=P['records'][sid]['parameters']) for _,p,_,c in sorted(expected)]
  states.update(r['status'] for r in out);pin=put(f'source_{k:03}.json',out);pins.append(pin);source_summary.append(dict(source_id=sid,outputs=len(out),states=dict(collections.Counter(r['status'] for r in out)),path=pin['path']))
  put('progress.json',dict(stage='SOURCE_COMMITTED',PID=os.getpid(),committed=k+1,total=265,output_rows=sum(x['outputs'] for x in source_summary),errors=len(errors),seconds=time.monotonic()-start,RSS=rss(),paid_opens=1,paid_bytes=286372))
  if (k+1)%20==0 or k+1==265:log(dict(stage='SOURCE_COMMITTED',done=k+1,total=265,errors=len(errors),states=dict(states),seconds=time.monotonic()-start,RSS=rss()))
 result=dict(status='COMPLETE_REAL265_WITH_LOCAL_ISSUES' if errors else 'COMPLETE_REAL265_SCOPED_CALCULATION_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,sources=265,expected_output_keys=expected_total,actual_output_rows=sum(r['outputs'] for r in source_summary),states=dict(states),errors=errors,source_summary=source_summary,paid_IO=paid,Arrow_bytes=arrowbytes,entry_RSS=entryrss,peak_self_RSS=rss(),seconds=time.monotonic()-start,math_count_added=0,API_count_added=0,labels_IC_effects=0)
 put('result.json',result);put('source_outputs_manifest.json',dict(files=pins,expected_output_keys=expected_total));put('project_open_events.json',open_events);log(dict(stage='TERMINAL',status=result['status'],sources=265,errors=len(errors),expected_keys=expected_total,actual_rows=result['actual_output_rows'],seconds=result['seconds'],RSS=rss()))
except BaseException:
 put('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),paid_IO=paid,seconds=time.monotonic()-start,RSS=rss()));put('project_open_events_failure.json',open_events);log(dict(stage='FAILED_SAVED',PID=os.getpid(),error=traceback.format_exc()));raise
