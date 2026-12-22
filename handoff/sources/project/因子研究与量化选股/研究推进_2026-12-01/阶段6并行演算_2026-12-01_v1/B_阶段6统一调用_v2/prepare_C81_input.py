"""One bounded accepted2020 cache projection shared by C81 component groups.
No original strings/ZIP; prices retain per-field QA, group-specific unit gates stay separate.
"""
from pathlib import Path
from datetime import date,datetime
import json,hashlib,csv,time,resource
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;NUM=H.parent;OUT=H/'C81_input';OUT.mkdir(exist_ok=True)
def pin(p):p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def checked(b):p=Path(b['path']);assert pin(p)=={k:b[k]for k in ['path','bytes','sha256']};return p
def main():
 start=time.monotonic();assert not(OUT/'input.npz').exists(),'NO_BLIND_REPEAT_CACHE_PASS'
 c=json.loads((NUM/'C_Formulaic历史价格变化率八项_v6/contract.json').read_text());source=json.loads(checked(c['cache_input_manifest']).read_text());uc=json.loads(checked(c['cache_unit_contract']).read_text());calendar=list(csv.DictReader(checked(c['calendar']).open()));dates=[x['session_date']for x in calendar]
 c9=json.loads((NUM/'C_Formulaic九项横截面组合_v4/contract.json').read_text());sched=json.loads(checked(c9['pool_schedule']).read_text());pids=sorted({p for v in sched['pools'].values()for p in v['eligible_native_ids']});assert len(pids)==2603 and len(dates)==253
 parts=source['parts'];assert len(parts)==64
 cols=['date','native_security_id','open','high','low','close','volume','field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','parquet_physical_ordinal']
 footerrows=sum(pq.ParquetFile(p['path']).metadata.num_rows for p in parts);filebytes=sum(Path(p['path']).stat().st_size for p in parts);assert footerrows<=1478286 and filebytes<=80*1024**2
 preflight=dict(status='APPROVED_TASK_BOUNDED_EXISTING_CACHE_PROJECTION',reason='C9 union2603 includes11 IDs absent from accepted C8 union2592; do not truncate historical ranks',parts=64,file_bytes=filebytes,decoded_cap=1478286,shape=[2603,253],fields=cols,output_cap_bytes=64*1024**2,RSS_cap_bytes=1024**3,original_source_reads=0,source_manifest=c['cache_input_manifest'],clock_model='reuse signed strict next-session model, actual publication NULL')
 (OUT/'preflight.json').write_text(json.dumps(preflight,ensure_ascii=False,indent=2)+'\n')
 shape=(len(pids),len(dates));fields=['open','high','low','close','volume'];mats={f:np.full(shape,np.nan)for f in fields};ordinal=np.full(shape,-1,np.int64);quality=np.full(shape,0xffffffff,np.uint32);close_ns=np.full(shape,-1,np.int64);available_ns=np.full(shape,-1,np.int64)
 dv=pa.array([date.fromisoformat(d)for d in dates]);pv=pa.array(pids,pa.int64());bar=pa.array([datetime.fromisoformat(x['close'])for x in calendar]);clock=pa.array([datetime.fromisoformat(x['assumed_available_at'])for x in calendar]);decoded=selected=0;logs=[];pa.set_cpu_count(2);pa.set_io_thread_count(2)
 for part in parts:
  p=checked(part);stat=p.stat();pf=pq.ParquetFile(p)
  for batch in pf.iter_batches(columns=cols,batch_size=4096,use_threads=False):
   decoded+=len(batch);assert decoded<=preflight['decoded_cap'];t=pa.Table.from_batches([batch]);t=t.filter(pc.and_(pc.is_in(t['date'],value_set=dv),pc.is_in(t['native_security_id'],value_set=pv)))
   if not len(t):continue
   ii=pc.index_in(t['native_security_id'],value_set=pv).to_numpy();jj=pc.index_in(t['date'],value_set=dv).to_numpy();assert np.all(ordinal[ii,jj]<0)and len(np.unique(ii*253+jj))==len(t)
   assert t['published_at'].null_count==t['available_at'].null_count==len(t)
   for field,value in [('unit_version',uc['unit_version']),('source_snapshot_id',source['source_snapshot_id']),('source_file_id',source['source_file_id'])]:assert pc.all(pc.equal(t[field],pa.scalar(value))).as_py()
   assert pc.all(pc.equal(t['bar_close_at'],pc.take(bar,pa.array(jj)))).as_py();assert pc.all(pc.equal(t['assumed_available_at'],pc.take(clock,pa.array(jj)))).as_py();assert pc.all(pc.less_equal(t['assumed_available_at'],pa.scalar(datetime.fromisoformat(c['time_policy']['signal'])))).as_py()
   q=t['field_issue_mask'].to_numpy();quality[ii,jj]=q
   for f,bit in zip(fields,range(5)):
    x=t[f].to_numpy();mask=256|512|(1<<bit)|(128 if f in ['open','high','low']else 0);good=((q&mask)==0)&np.isfinite(x)&(x>=0 if f=='volume'else x>0);mats[f][ii,jj]=np.where(good,x,np.nan)
   ordinal[ii,jj]=t['parquet_physical_ordinal'].to_numpy();close_ns[ii,jj]=t['bar_close_at'].cast(pa.timestamp('ns',tz='UTC')).cast(pa.int64()).to_numpy();available_ns[ii,jj]=t['assumed_available_at'].cast(pa.timestamp('ns',tz='UTC')).cast(pa.int64()).to_numpy();selected+=len(t)
  assert(p.stat().st_size,p.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns);logs.append(part)
 np.savez(OUT/'input.npz',**mats,ordinal=ordinal,field_issue_mask=quality,bar_close_ns=close_ns,assumed_available_ns=available_ns,pids=np.array(pids,np.int64));output=pin(OUT/'input.npz');assert output['bytes']<=preflight['output_cap_bytes'];rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=preflight['RSS_cap_bytes']
 result=dict(status='PASS_BOUNDED_C81_PREPARED_INPUT_NOT_FEATURE_ACCEPTANCE',checkpoint=output,dates=dates,pids=pids,shape=list(shape),selected=selected,decoded=decoded,parts=logs,source_manifest=c['cache_input_manifest'],unit_contract=c['cache_unit_contract'],calendar=c['calendar'],signal=c['time_policy']['signal'],actual_publication='all observed published_at/available_at NULL',unit_policy='not globally applied; each math group must reuse its exact accepted scaffold; raw QA retained',perfield_masks={f:256|512|(1<<i)|(128 if f in ['open','high','low']else 0)for i,f in enumerate(fields)},seconds=time.monotonic()-start,peak_RSS_bytes=rss,original_source_reads=0,cache_projection_passes=1)
 (OUT/'receipt.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print({k:v for k,v in result.items()if k in ['status','selected','decoded','shape','seconds','peak_RSS_bytes']},flush=True)
if __name__=='__main__':main()
