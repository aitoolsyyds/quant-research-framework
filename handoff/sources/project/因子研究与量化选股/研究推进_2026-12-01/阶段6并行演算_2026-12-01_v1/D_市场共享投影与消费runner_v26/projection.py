"""Counted projected V16 reads; committed source-RGs reused by all consumers."""
import io,json,os,resource,sys
from pathlib import Path
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from spool import Spool,atomic_json
class BudgetError(RuntimeError): pass
class Meter:
    def __init__(self,total_cap,bucket_caps,used=0):
        self.cap=total_cap;self.total=used;self.bucket_caps=bucket_caps;self.buckets={};self.events=[]
    def charge(self,bucket,offset,size):
        if size<0 or self.total+size>self.cap or self.buckets.get(bucket,0)+size>self.bucket_caps[bucket]: raise BudgetError('READ_CAP_BEFORE_IO')
        self.total+=size;self.buckets[bucket]=self.buckets.get(bucket,0)+size;self.events.append((bucket,offset,size))
class Counted(io.RawIOBase):
    def __init__(self,path,meter,key):self.f=open(path,'rb',buffering=0);self.meter=meter;self.key=key
    def readable(self):return True
    def seekable(self):return True
    def tell(self):return self.f.tell()
    def seek(self,offset,whence=0):return self.f.seek(offset,whence)
    def read(self,n=-1):
        if n<0:raise BudgetError('UNBOUNDED_READ_REJECT')
        off=self.f.tell();self.meter.charge(self.key,off,n);b=self.f.read(n)
        if len(b)!=n:
            delta=n-len(b);self.meter.total-=delta;self.meter.buckets[self.key]-=delta;self.meter.events[-1]=(self.key,off,len(b));raise IOError('SHORT_READ_ACTUAL_COUNT_RETAINED')
        return b
    def readinto(self,b):x=self.read(len(b));b[:len(x)]=x;return len(x)
    def close(self):
        if not self.closed:self.f.close()
        super().close()
def rss_bytes():
    v=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(v if sys.platform=='darwin' else v*1024)
def check_stat(p):
    s=Path(p['path']).stat()
    if (s.st_size,s.st_mtime_ns)!=(p['bytes'],p['mtime_ns']):raise ValueError('PINNED_SOURCE_STAT_DRIFT')
def chunk_overlap(events,rg):
    # Counts actual read transfers overlapping selected chunks, including retries.
    ranges=sorted((x['start'],x['end'])for x in rg['chunks']);spans=[]
    for a,b in ranges:
        if spans and a<=spans[-1][1]:spans[-1]=(spans[-1][0],max(b,spans[-1][1]))
        else:spans.append((a,b))
    return sum(max(0,min(off+n,b)-max(off,a))for _,off,n in events for a,b in spans)

def retain_monthly(t,targets,month):
    ids=set(targets)|{107345,108317,108939};rows=t.to_pylist();keep=[]
    by={}
    for i,r in enumerate(rows):
        if r['permaticker'] in ids and r['month']<=month:by.setdefault(r['permaticker'],[]).append((r['month'],i))
    for native,items in by.items():
        items.sort()
        if len({m for m,i in items})!=len(items):raise ValueError('DUPLICATE_NATIVE_MONTH')
        # 120 observed rows for targets; diagnostics only endpoint. FAM <=7 slots
        # are already inside last120, no inserted calendar observations.
        keep.extend(i for m,i in (items[-120:] if native in targets else items if items[-1][0]==month else []) if native in targets or m==month)
    keep.sort();return t.take(pa.array(keep,type=pa.int64()))

def project_all(plan,run,targets,contract,initial_used=0):
    root=Path(run);root.mkdir(parents=True,exist_ok=True);store=Spool(root/'spool');caps=contract['budgets']
    bucketcaps={f'{p["kind"]}_{p["bucket"]}':caps[p['kind']+'_bucket_read_cap']for p in plan['parts']}
    meter=Meter(caps['global_actual_input_bytes_cap'],bucketcaps,used=initial_used)
    pa.set_cpu_count(2);pa.set_io_thread_count(2);completed=[]
    for p in plan['parts']:
        check_stat(p);bucketkey=f'{p["kind"]}_{p["bucket"]}'
        for rg in p['row_groups']:
            key=f'{bucketkey}_{rg["row_group"]}';source={k:p[k]for k in ['path','bytes','mtime_ns','existing_checksum','columns']};source['RG']=rg
            previous=store.existing(key,source)
            if previous:
                d=previous['details'];meter.total+=d['actual_read_bytes'];meter.buckets[bucketkey]=meter.buckets.get(bucketkey,0)+d['actual_read_bytes']
                if meter.total>meter.cap or meter.buckets[bucketkey]>bucketcaps[bucketkey]:raise BudgetError('RESUME_CAP')
                completed.append({'key':key,**d});continue
            stage=store.begin(key,source);start=meter.total;eventstart=len(meter.events)
            try:
                with Counted(p['path'],meter,bucketkey) as f:
                    pf=pq.ParquetFile(f,pre_buffer=False)
                    if pf.metadata.row_group(rg['row_group']).num_rows!=rg['rows']:raise ValueError('RG_DRIFT')
                    # Max RG=65536 proven by footer; one RG read exactly once.
                    t=pf.read_row_group(rg['row_group'],columns=p['columns'],use_threads=False)
                if {n:str(t.schema.field(n).type)for n in p['columns']}!=p['schema']:raise ValueError('EXACT_SCHEMA_DRIFT')
                if t.num_rows!=rg['rows'] or t.nbytes>caps['active_input_Arrow_budget']:raise BudgetError('ARROW_INPUT_CAP')
                t=t.append_column('v16_bucket',pa.array([p['bucket']]*t.num_rows,type=pa.uint8()))
                t=t.append_column('v16_file_ordinal',pa.array(range(rg['file_row_start'],rg['file_row_start']+t.num_rows),type=pa.uint64()))
                source_native_ids=sorted(set(t['permaticker'].to_pylist()));partitions=[]
                if p['kind']=='monthly':
                    t=retain_monthly(t,targets,contract['target']['month'])
                    with (stage/'data.parquet').open('wb')as out:pq.write_table(t,out,compression='zstd')
                    partitions=[{'month':'TARGET_HISTORY','row_group':0,'rows':t.num_rows}]
                else:
                    # Each sourceRG -> one narrow spool file, one outputRG/month.
                    dates=t['date'].to_pylist();months={}
                    for i,d in enumerate(dates):months.setdefault(d.strftime('%Y-%m')if d else '__UNKNOWN_MONTH__',[]).append(i)
                    with pq.ParquetWriter(stage/'data.parquet',t.schema,compression='zstd')as writer:
                        for out_rg,(month,indices)in enumerate(sorted(months.items())):
                            sub=t.take(pa.array(indices,type=pa.int64()));writer.write_table(sub,row_group_size=max(1,len(indices)))
                            partitions.append({'month':month,'row_group':out_rg,'rows':len(indices)})
                check_stat(p)
                if rss_bytes()>caps['RSS_bytes']:raise BudgetError('RSS_CAP')
                details={'native_ids':source_native_ids,'kind':p['kind'],'bucket':p['bucket'],'source_RG':rg['row_group'],'decoded_source_rows':rg['rows'],'retained_rows':t.num_rows,'partitions':partitions,'actual_read_bytes':meter.total-start,'selected_chunk_transfer_bytes':chunk_overlap(meter.events[eventstart:],rg),'read_events':[list(e)for e in meter.events[eventstart:]],'max_RSS_bytes':rss_bytes()}
                if sum(x.stat().st_size for x in (root/'spool').rglob('*.parquet'))>caps['external_spill_cap_bytes']:raise BudgetError('SPOOL_DISK_CAP')
                details['column_transfer_bytes']={x['column']:sum(max(0,min(off+n,x['end'])-max(off,x['start']))for _,off,n in meter.events[eventstart:])for x in rg['chunks']}
                details['nonselected_or_metadata_transfer_bytes']=details['actual_read_bytes']-details['selected_chunk_transfer_bytes']
                r=store.commit(key,source,details);completed.append({'key':key,**r['details']})
                atomic_json(root/'progress.json',{'status':'PROJECTING','committed_RG':len(completed),'actual_read_bytes':meter.total,'last':key});print('COMMITTED',key,meter.total,flush=True)
            except BaseException as e:
                atomic_json(stage/'failure.json',{'error':repr(e),'actual_read_bytes':meter.total-start,'read_events':meter.events[eventstart:],'state':'UNCERTAIN_SOURCE_READ_NO_AUTO_RETRY'});raise
            finally:meter.events.clear()
    summary={'status':'COMPLETE_SHARED_PROJECTION','parts':completed,'actual_read_bytes':meter.total,'physical_rows':sum(x['decoded_source_rows']for x in completed),'source_RG_reads':len(completed),'source_payload_hashes':0}
    summary['daily_namespace_classes']=len({n for x in completed if x['kind']=='daily' for n in x['native_ids']})
    if any(p['kind']=='daily'for p in plan['parts']) and summary['daily_namespace_classes']!=16969:raise ValueError('FULL_NAMESPACE_CLASS_COUNT_MISMATCH')
    atomic_json(root/'projection.json',summary);return summary
