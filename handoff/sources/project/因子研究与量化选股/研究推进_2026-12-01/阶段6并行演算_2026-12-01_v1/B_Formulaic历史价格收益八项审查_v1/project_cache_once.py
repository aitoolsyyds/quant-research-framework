"""One bounded existing-cache projection for eight-formula independent QA."""
from pathlib import Path
from datetime import date,datetime
import json,hashlib,csv,sys,time,resource
sys.dont_write_bytecode=True
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic历史价格变化率八项_v6'
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  while b:=f.read(1048576):h.update(b)
 return h.hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'];return p
def main():
 start=time.monotonic();assert not(H/'bounded_eight_input.npz').exists()
 cfg=json.loads((C/'contract.json').read_text());schedule=json.loads(checked(cfg['pool_schedule']).read_text());calendar=list(csv.DictReader(checked(cfg['calendar']).open()));dates=[r['session_date']for r in calendar];pids=schedule['raw_request_union'];assert len(dates)==253 and len(pids)==len(set(pids))==2592
 idx={p:i for i,p in enumerate(pids)};di={date.fromisoformat(d):i for i,d in enumerate(dates)};us=json.loads(checked(cfg['units']).read_text());assert len(us)==len({r['native_security_id']for r in us})==2592;assert{r['native_security_id']for r in us}==set(pids)
 shape=(2592,253);units=np.ones(shape,bool)
 for r in us:units[idx[r['native_security_id']]]=[not r['explicit_unit_class']and(r['common_unit_start']is None or d>=r['common_unit_start'])for d in dates]
 fields=['open','high','low','close','volume'];mats={f:np.full(shape,np.nan)for f in fields};ordinals=np.full(shape,-1,np.int64);source=json.loads(checked(cfg['cache_input_manifest']).read_text());unitc=json.loads(checked(cfg['cache_unit_contract']).read_text());cols=['date','native_security_id',*fields,'field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','parquet_physical_ordinal']
 decoded=selected=0;logs=[];pa.set_cpu_count(2);pa.set_io_thread_count(2)
 datevalues=pa.array(list(di));nativevalues=pa.array(pids,pa.int64());barclocks=pa.array([datetime.fromisoformat(r['close'])for r in calendar]);modelclocks=pa.array([datetime.fromisoformat(r['assumed_available_at'])for r in calendar])
 for part in source['parts']:
  p=Path(part['path']);st=p.stat();assert st.st_size==part['bytes']and sha(p)==part['sha256'];pf=pq.ParquetFile(p);names=pf.schema_arrow.names;compressed=sum(pf.metadata.row_group(r).column(names.index(f)).total_compressed_size for r in range(pf.num_row_groups)for f in cols)
  for batch in pf.iter_batches(columns=cols,batch_size=4096,use_threads=False):
   decoded+=len(batch);assert decoded<=1478286
   tab=pa.Table.from_batches([batch]);tab=tab.filter(pc.and_(pc.is_in(tab['date'],value_set=datevalues),pc.is_in(tab['native_security_id'],value_set=nativevalues)))
   if not len(tab):continue
   ii=pc.index_in(tab['native_security_id'],value_set=nativevalues).to_numpy(zero_copy_only=False);jj=pc.index_in(tab['date'],value_set=datevalues).to_numpy(zero_copy_only=False);assert np.all(ordinals[ii,jj]<0)and len(np.unique(ii*253+jj))==len(tab)
   assert tab['published_at'].null_count==tab['available_at'].null_count==len(tab)
   for f,v in [('unit_version',unitc['unit_version']),('source_snapshot_id',source['source_snapshot_id']),('source_file_id',source['source_file_id'])]:assert pc.all(pc.equal(tab[f],pa.scalar(v))).as_py()
   assert pc.all(pc.equal(tab['bar_close_at'],pc.take(barclocks,pa.array(jj)))).as_py()
   assert pc.all(pc.equal(tab['assumed_available_at'],pc.take(modelclocks,pa.array(jj)))).as_py()
   assert pc.all(pc.less_equal(tab['assumed_available_at'],pa.scalar(datetime.fromisoformat(cfg['time_policy']['signal'])))).as_py()
   mask=tab['field_issue_mask'].to_numpy(zero_copy_only=False)
   for f,bit in zip(fields,range(5)):
    v=tab[f].to_numpy(zero_copy_only=False);q=256|512|(1<<bit)|(128 if f in ['open','high','low']else 0);good=((mask&q)==0)&np.isfinite(v)&(v>=0 if f=='volume'else v>0)&units[ii,jj];mats[f][ii,jj]=np.where(good,v,np.nan)
   ordinals[ii,jj]=tab['parquet_physical_ordinal'].to_numpy(zero_copy_only=False);selected+=len(tab)
  assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
  logs.append(dict(path=str(p),bytes=st.st_size,sha256=part['sha256'],projected_compressed_bytes=compressed,columns=cols))
 np.savez(H/'bounded_eight_input.npz',**mats,ordinal=ordinals,units=units,pids=np.array(pids,np.int64))
 result=dict(status='PASS_BOUND_CACHE_PROJECTED_CHECKPOINT',selected=selected,decoded=decoded,dates=dates,pids=2592,shape=list(shape),fields=fields,cache_parts=logs,source_snapshot_id=source['source_snapshot_id'],source_file_id=source['source_file_id'],unit_version=unitc['unit_version'],time_policy=cfg['time_policy'],calendar=cfg['calendar'],unit_metadata=cfg['units'],signal=cfg['time_policy']['signal'],actual_publish_available='NULL observed; expectedclock model not measuredreceipt',checkpoint=dict(path=str(H/'bounded_eight_input.npz'),bytes=(H/'bounded_eight_input.npz').stat().st_size,sha256=sha(H/'bounded_eight_input.npz')),elapsed_seconds=time.monotonic()-start,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,original_source_reads=0,cache_body_passes=1,raw_quality_mask_preserved=False,quality='perfield bitmask/domain/unit applied toNaN; originalordinal retained; no pricefill/no calendarcompression')
 (H/'projection_receipt.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k in ['status','selected','decoded','shape','elapsed_seconds','RSS','checkpoint']}),flush=True)
if __name__=='__main__':main()

