"""Fixed C47 phase runner. Exact one-buffer cached inputs, no old result readers."""
from pathlib import Path
import os,sys,json,time,hashlib,resource,shutil,traceback,io
os.environ['OMP_NUM_THREADS']='2';os.environ['OPENBLAS_NUM_THREADS']='2'
import pyarrow as pa,pyarrow.parquet as pq
import numpy as np
from runtime import Runtime,PLAN,VERSION
from loaders import Meter,daily,monthly
H=Path(__file__).resolve().parent

def main():
 phase=sys.argv[1]
 if phase not in ['daily','monthly']:raise ValueError('FIXED_PHASE')
 ready=json.loads((H/'CODE_READY.json').read_text())
 for r in ready['code_pins']:
  b=Path(r['path']).read_bytes()
  if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('FROZEN_CODE_DRIFT')
 out=H/(phase+'_run1');out.mkdir(exist_ok=False)
 start=time.time();files=[];output_bytes=0;meter=Meter(phase,out);checkpoint={};ctx=None;rt=None
 def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 def put(name,obj):
  nonlocal output_bytes
  b=(json.dumps(obj,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode();output_bytes+=len(b)
  if output_bytes>PLAN['caps']['output']:raise RuntimeError('OUTPUT_CAP')
  p=out/name;p.write_bytes(b);files.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return files[-1]
 def mark(stage,**kw):
  checkpoint.update(stage=stage,PID=os.getpid(),elapsed=time.time()-start,RSS_peak=rss(),input_bytes=meter.bytes,**kw);(out/'progress.json').write_text(json.dumps(checkpoint,ensure_ascii=False,indent=2)+'\n');print(json.dumps(checkpoint,ensure_ascii=False),flush=True)
 def check():
  if rss()>PLAN['caps']['RSS']:raise RuntimeError('RSS_CAP')
  if time.time()-start>600:raise RuntimeError('WALL_TARGET_EXCEEDED_CHECKPOINT_SAVED')
 try:
  if shutil.disk_usage(H).free<2*1024**3:raise RuntimeError('DISK_LT2GiB')
  pa.set_cpu_count(2);pa.set_io_thread_count(2);mark('START_INPUT_NOT_OPENED',body_opens=0)
  rt=Runtime();mark('FROZEN_COMPONENTS_AND_EXACT_ROLE_PRECHECK_COMPLETE',body_opens=0)
  ctx,summary,arrays=(daily if phase=='daily' else monthly)(meter);check();mark('ONE_PASS_INPUT_PREPARED',decoded=meter.decoded_rows)
  axes=put('prepared_axes.json',dict(version=VERSION,native_axis=ctx.ids,calendar=ctx.cal,pools=ctx.dto['pools'],schedule=ctx.schedules,source_readset=meter.refs,locator_rule='ordinals[index(native),calendar_index] is original physical Parquet ordinal. Absent=-1. Daily leaf field names retained. Monthly endpoint is last observed closeadj; monthly volume locator is month+native in approved volume input. Count lower uses endpoint ordinal; upper uses original security_index minimum-date row, not IPO. Qualification full roster and source pins retained.',summary=summary))
  # Small bounded selected matrix, once-written reusable source checkpoint.
  b=io.BytesIO();np.savez_compressed(b,**arrays);raw=b.getvalue();output_bytes+=len(raw)
  if output_bytes>PLAN['caps']['output']:raise RuntimeError('OUTPUT_CAP')
  p=out/'prepared_inputs.npz';p.write_bytes(raw);files.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()));del b,raw,arrays
  ctx.input_refs=[dict(path=axes['path'],sha256=axes['sha256'],prepared_locator_file=str(p))]
  total=0;counts={};sids=PLAN[phase+'_sources']
  for sid in sids:
   z=rt.calculate(sid,ctx);check();rows=z.pop('rows');assert len(rows)==2590 and len({r['security_id'] for r in rows})==2590
   for r in rows:
    assert r['origin']=='REAL' and r['test_only'] is False and r['score'] is None and not r['adoption_or_order']
    if r['status']!='VALID':assert r['raw'] is None
    if r['latest_input_available_at'] is not None:assert ctx.clock(r['latest_input_available_at'])<=ctx.clock(PLAN['signal'])
   # Flatten variable public metadata/trace containers as canonical JSON strings; raw/NULL/types stay typed.
   flat=[]
   for r in rows:
    q={}
    for k,v in r.items():q[k]=json.dumps(v,ensure_ascii=False,separators=(',',':'),allow_nan=False) if isinstance(v,(dict,list)) else v
    flat.append(q)
   table=pa.Table.from_pylist(flat);sink=pa.BufferOutputStream();pq.write_table(table,sink,compression='zstd');raw=sink.getvalue().to_pybytes();output_bytes+=len(raw)
   if output_bytes>PLAN['caps']['output']:raise RuntimeError('OUTPUT_CAP')
   name=sid.replace(':','_')+'.parquet';p=out/name;p.write_bytes(raw);files.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),rows=len(rows),source_id=sid));counts[sid]={s:sum(r['status']==s for r in rows) for s in ['VALID','NULL','HELD']};total+=len(rows)
   put(sid.replace(':','_')+'_trace.json',z);del flat,table,raw,rows,z
   mark('SOURCE_COMPLETE',source_id=sid,source_counts=counts[sid],completed_sources=len(counts),total_rows=total,output_bytes=output_bytes);check()
  assert len(meter.seen)==len(meter.refs)
  result=dict(status='COMPLETE_REAL_FIXED202012_DYNAMIC_CONTEXT_ONLY',phase=phase,version=VERSION,PID=os.getpid(),actualexit=0,elapsed=time.time()-start,RSS_peak=rss(),body_input_bytes=meter.bytes,expected_input_bytes=PLAN[phase+'_bytes'],input_files=len(meter.seen),decoded_rows=meter.decoded_rows,source_count=len(sids),rows=total,counts=counts,output_bytes_before_final=output_bytes,raw_original_source_reads=0,old_factor_result_reads=0,actual_publication_unknown=True,effect_runs=0,limitation='Fixed snapshot and conditional historical rosters; no strict historical PIT proof or efficacy. Raw scalar component values are not scores/orders/wealth labels.')
  put('run_result.json',result);put('generation_manifest.json',dict(status=result['status'],files=files.copy(),output_bytes=output_bytes));mark('COMPLETE',actualexit=0)
 except BaseException as e:
  mark('FAILED',error=repr(e),actualexit=1);(out/'failure.txt').write_text(traceback.format_exc());raise
if __name__=='__main__':main()
