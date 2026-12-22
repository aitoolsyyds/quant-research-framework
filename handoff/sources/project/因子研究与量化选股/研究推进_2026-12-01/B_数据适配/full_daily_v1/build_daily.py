"""Single-pass normalization with incomplete manifests,bounded buffers,and local quarantine."""
import argparse,hashlib,json,os,shutil,sys,time,traceback
from datetime import datetime,timezone
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from daily_store import VERSION,BUCKETS,SNAPSHOT,PRICE_FIELDS,SOURCE_COLUMNS,UNITS

OUT=Path(__file__).resolve().parent
ROOT=OUT.parents[3]
SOURCE=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/stocks.parquet'
REVIEW=ROOT/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01'
MASTER=REVIEW/'derived/security_master_native.csv'
CAL=ROOT/'因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
QA=REVIEW/'derived/full_price_quality_summary.json'
BUFFER_ROWS=65536

def now():return datetime.now(timezone.utc).isoformat()
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def atomic(path,data):
    temp=path.with_suffix(path.suffix+'.tmp');temp.write_text(json.dumps(data,ensure_ascii=False,indent=2,default=str)+'\n');temp.replace(path)

def preflight():
    f=pq.ParquetFile(SOURCE);free=shutil.disk_usage(OUT).free
    assert all(c in f.schema_arrow.names for c in SOURCE_COLUMNS)
    master=pd.read_csv(MASTER,dtype={'permaticker':str},keep_default_na=False)
    assert not master.ticker.duplicated().any() and not master.permaticker.duplicated().any()
    data={'status':'PASS' if free>22*1024**3 else 'INSUFFICIENT_DISK','source_path':str(SOURCE),'source_bytes':SOURCE.stat().st_size,
        'source_rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'schema':str(f.schema_arrow),
        'uncompressed_source_bytes':sum(f.metadata.row_group(i).total_byte_size for i in range(f.num_row_groups)),
        'free_bytes':free,'estimated_output_bytes_range':[2*1024**3,6*1024**3],'conservative_output_ceiling_bytes':12*1024**3,
        'extra_free_reserve_bytes':10*1024**3,'bucket_count':BUCKETS,'buffer_target_rows_per_bucket':BUFFER_ROWS,
        'projected_schema':'original ticker/date/OHLCV/closeadj/closeunadj/lastupdated + native ID/source ordinal/quality/availability',
        'master_rows':len(master),'mapping_policy':'exact same-source master ticker;unknowns quarantined,not silently aliased',
        'read_policy':'one full physical stream for real need;no re-download or full-source hash;no date truncation',
        'source_range_footer':{'min':min(f.metadata.row_group(i).column(1).statistics.min for i in range(f.num_row_groups)),
        'max':max(f.metadata.row_group(i).column(1).statistics.max for i in range(f.num_row_groups))}}
    atomic(OUT/'preflight.json',data)
    if data['status']!='PASS':raise RuntimeError('disk preflight failed')
    return data


def build(sample=False,sample_dir=None):
    pf=preflight();folder=OUT/((sample_dir or 'sample_store') if sample else 'store')
    if folder.parent!=OUT:raise ValueError('sample output must be direct child of own output directory')
    if sample_dir and not sample:raise ValueError('sample-dir only for bounded sample,not second production run')
    folder.mkdir(exist_ok=True)
    lock=folder/'build.lock'
    fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY);os.write(fd,str(os.getpid()).encode());os.close(fd)
    if (folder/'manifest.json').exists():raise RuntimeError('existing store cannot be overwritten;one launch only')
    f=pq.ParquetFile(SOURCE);initial_stat=(SOURCE.stat().st_size,SOURCE.stat().st_mtime_ns)
    master=pd.read_csv(MASTER,dtype={'permaticker':np.int64},keep_default_na=False)
    symbols=pa.array(master.ticker.tolist());ids=pa.array(master.permaticker,type=pa.int64());pidarray=master.permaticker.to_numpy()
    cal=pd.read_csv(CAL);days=np.asarray(pd.to_datetime(cal.session_date).values,dtype='datetime64[D]')
    closes=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns').astype('int64').to_numpy();caldays=pa.array([pd.Timestamp(x).date() for x in days],type=pa.date32())
    schema=pa.schema([('ticker',pa.string()),('date',pa.date32()),*[(x,pa.float64()) for x in PRICE_FIELDS],('lastupdated',pa.date32()),
        ('permaticker',pa.int64()),('source_row_id',pa.int64()),('field_issue_mask',pa.uint16()),('zero_volume',pa.bool_()),
        ('bar_close_at',pa.timestamp('ns','UTC')),('available_at',pa.timestamp('ns','UTC'))],
        metadata={b'version':VERSION.encode(),b'snapshot_id':SNAPSHOT.encode(),b'original_source':str(SOURCE).encode(),b'units':json.dumps(UNITS).encode()})
    writers={};buffers={k:[] for k in range(BUCKETS)};buffer_counts=np.zeros(BUCKETS,dtype=np.int64)
    counts={x:0 for x in ['rows','mapped','quarantined','zero_volume','non_session','missing_availability',*['bad_'+x for x in PRICE_FIELDS],'bad_ohlc_order']}
    written=np.zeros(BUCKETS,dtype=np.int64);security_counts=np.zeros(len(master),dtype=np.int64)
    minday=np.full(len(master),2**31-1,dtype=np.int64);maxday=np.full(len(master),-2**31,dtype=np.int64)
    unknown={};quarantine_writer=None;exception_count=0;start=time.time()
    code={str(p):sha(p) for p in [Path(__file__),OUT/'daily_store.py']}
    state={'status':'INCOMPLETE_BUILDING','data_complete':False,'scope':'SOURCE_ROW_GROUP_SAMPLE' if sample else 'ALL_SOURCE_ROWS','version':VERSION,
       'snapshot_id':SNAPSHOT,'pid':os.getpid(),'started_at':now(),'source':{'path':str(SOURCE),'bytes':initial_stat[0],'mtime_ns':initial_stat[1],
       'footer_rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'binding':'existing source receipts plus stat/schema/footer;no new full-file hash'},
       'bucket_count':BUCKETS,'units':UNITS,'code_sha256':code,'source_master':{'path':str(MASTER),'sha256':sha(MASTER)},
       'calendar':{'path':str(CAL),'sha256':sha(CAL)},'source_qa_path':str(QA),'counts':counts,'bucket_written_rows':written.tolist(),
       'exclusions':'none by date,venue,common category or current survival;all original history retained'}
    atomic(folder/'manifest.json',state)
    def update():
        state.update(updated_at=now(),elapsed_seconds=round(time.time()-start,2),counts=counts.copy(),bucket_written_rows=written.tolist(),
                     buffered_rows=int(buffer_counts.sum()),unknown_tickers=unknown.copy(),parse_exception_values=exception_count)
        atomic(folder/'manifest.json',state)
        with (folder/'progress.jsonl').open('a') as log:log.write(json.dumps({k:state[k] for k in ['updated_at','elapsed_seconds','counts','buffered_rows']})+'\n')
    def flush(bucket):
        if not buffers[bucket]:return
        tab=pa.concat_tables(buffers[bucket]);buffers[bucket]=[];buffer_counts[bucket]=0
        if bucket not in writers:writers[bucket]=pq.ParquetWriter(folder/f'bucket_{bucket:02d}.parquet',schema,compression='zstd',compression_level=3,use_dictionary=['ticker','permaticker'],write_statistics=True)
        writers[bucket].write_table(tab,row_group_size=BUFFER_ROWS);written[bucket]+=len(tab)
    try:
        # Sample reads only group0;production reads all372 exactly once in source order.
        groups=[0] if sample else None
        for batchno,batch in enumerate(f.iter_batches(batch_size=122880,columns=SOURCE_COLUMNS,row_groups=groups,use_threads=False)):
            n=batch.num_rows;raw=pa.Table.from_batches([batch]);arrays={};exceptions=[]
            ordinal=np.arange(counts['rows'],counts['rows']+n,dtype=np.int64)
            for col in ['date','lastupdated']:
                parsed=pc.cast(pc.strptime(raw[col],format='%Y-%m-%d',unit='s',error_is_null=True),pa.date32())
                arrays[col]=parsed
                bad=pc.is_null(parsed).to_numpy()
                if bad.any():exceptions.extend({'source_row_id':int(ordinal[j]),'field':col,'raw_value':raw[col][j].as_py(),'reason':'UNPARSEABLE_DATE'} for j in np.flatnonzero(bad))
            for col in PRICE_FIELDS:
                text=raw[col];masked=pc.if_else(pc.is_in(text,value_set=pa.array(['','N/A','NA','NaN','null'])),None,text)
                try:arrays[col]=pc.cast(masked,pa.float64())
                except pa.ArrowInvalid:
                    numbers=pd.to_numeric(text.to_pandas(),errors='coerce');arrays[col]=pa.array(numbers,type=pa.float64())
                missing=pc.is_null(arrays[col]).to_numpy()
                if missing.any():exceptions.extend({'source_row_id':int(ordinal[j]),'field':col,'raw_value':text[j].as_py(),'reason':'MISSING_OR_UNPARSEABLE_NUMERIC'} for j in np.flatnonzero(missing))
            if exceptions:
                exception_count+=len(exceptions)
                with (folder/'parse_exceptions.jsonl').open('a') as side:
                    for row in exceptions:side.write(json.dumps(row,ensure_ascii=False)+'\n')
            values={col:arrays[col].to_numpy(zero_copy_only=False) for col in PRICE_FIELDS}
            flags=np.zeros(n,dtype=np.uint16)
            for bit,col in enumerate(['open','high','low','close','volume','closeadj','closeunadj']):
                bad=~np.isfinite(values[col]) | (values[col]<0 if col=='volume' else values[col]<=0)
                flags|=bad.astype(np.uint16)<<bit;counts['bad_'+col]+=int(bad.sum())
            o,h,l,c=[values[x] for x in ['open','high','low','close']]
            order=np.isfinite(o)&np.isfinite(h)&np.isfinite(l)&np.isfinite(c)&((h<l)|(h<o)|(h<c)|(l>o)|(l>c))
            flags|=order.astype(np.uint16)<<7;counts['bad_ohlc_order']+=int(order.sum())
            zerovol=np.isfinite(values['volume'])&(values['volume']==0);counts['zero_volume']+=int(zerovol.sum())
            session_index=pc.index_in(arrays['date'],value_set=caldays)
            nonsession=pc.is_null(session_index).to_numpy();flags|=nonsession.astype(np.uint16)<<8;counts['non_session']+=int(nonsession.sum())
            bar_close=pc.take(pa.array(closes,type=pa.timestamp('ns','UTC')),session_index)
            date_int=pc.fill_null(pc.cast(arrays['date'],pa.int32()),-2**31).to_numpy().astype(np.int64)
            positions=np.searchsorted(days.astype('int64'),date_int,side='right')
            availbad=(date_int==-2**31)|(positions>=len(days));flags|=availbad.astype(np.uint16)<<9;counts['missing_availability']+=int(availbad.sum())
            available=pa.array(closes[np.minimum(positions,len(days)-1)],mask=availbad,type=pa.timestamp('ns','UTC'))
            matched_index=pc.index_in(raw['ticker'],value_set=symbols);native=pc.take(ids,matched_index)
            indices=pc.fill_null(matched_index,-1).to_numpy().astype(np.int64);known=indices>=0
            mappedpid=pc.fill_null(native,-1).to_numpy().astype(np.int64)
            counts['rows']+=n;counts['mapped']+=int(known.sum());counts['quarantined']+=int((~known).sum())
            security_counts+=np.bincount(indices[known],minlength=len(master))
            np.minimum.at(minday,indices[known],date_int[known]);np.maximum.at(maxday,indices[known],date_int[known])
            columns={'ticker':raw['ticker'],'date':arrays['date'],**{col:arrays[col] for col in PRICE_FIELDS},'lastupdated':arrays['lastupdated'],
                     'permaticker':native,'source_row_id':pa.array(ordinal),'field_issue_mask':pa.array(flags),'zero_volume':pa.array(zerovol),
                     'bar_close_at':bar_close,'available_at':available}
            table=pa.Table.from_arrays([columns[x] for x in schema.names],schema=schema)
            if (~known).any():
                q=table.filter(pa.array(~known));q=q.append_column('quarantine_reason',pa.array(['UNMAPPED_NATIVE_TICKER']*len(q)))
                for sym in pc.unique(q['ticker']).to_pylist():unknown[sym]=unknown.get(sym,0)+int(pc.sum(pc.cast(pc.equal(q['ticker'],sym),pa.int64())).as_py())
                if quarantine_writer is None:quarantine_writer=pq.ParquetWriter(folder/'quarantine.parquet',q.schema,compression='zstd')
                quarantine_writer.write_table(q)
            # Stable bucket sort plus copying slices prevents tiny slices retaining whole source batches.
            buckets=np.where(known,mappedpid%BUCKETS,BUCKETS);orderidx=np.argsort(buckets,kind='stable')
            sorted_table=table.take(pa.array(orderidx));sorted_buckets=buckets[orderidx]
            keys,starts,lengths=np.unique(sorted_buckets,return_index=True,return_counts=True)
            for key,offset,length in zip(keys,starts,lengths):
                if key==BUCKETS:continue
                key=int(key);part=sorted_table.slice(int(offset),int(length)).take(pa.array(np.arange(length,dtype=np.int32)))
                buffers[key].append(part);buffer_counts[key]+=int(length)
                if buffer_counts[key]>=BUFFER_ROWS:flush(key)
            update()
            if batchno%20==0:print(json.dumps({'pid':os.getpid(),'rows':counts['rows'],'elapsed':round(time.time()-start,1)}),flush=True)
        for bucket in range(BUCKETS):flush(bucket)
        for writer in writers.values():writer.close()
        if quarantine_writer:quarantine_writer.close()
        writers={};quarantine_writer=None
        assert (SOURCE.stat().st_size,SOURCE.stat().st_mtime_ns)==initial_stat,'source changed during scan'
        assert counts['rows']==counts['mapped']+counts['quarantined']==int(written.sum())+counts['quarantined']
        if not sample:assert counts['rows']==f.metadata.num_rows
        partition=[]
        for bucket in range(BUCKETS):
            path=folder/f'bucket_{bucket:02d}.parquet'
            if not path.exists():continue
            footer=pq.ParquetFile(path);assert footer.metadata.num_rows==written[bucket]
            partition.append({'bucket':bucket,'path':str(path),'rows':footer.metadata.num_rows,'row_groups':footer.num_row_groups,'bytes':path.stat().st_size})
        summary=master[['ticker','permaticker']].copy();summary['source_rows']=security_counts;summary['bucket']=pidarray%BUCKETS
        summary['source_min_date']=[str(np.datetime64(int(x),'D')) if x!=2**31-1 else None for x in minday]
        summary['source_max_date']=[str(np.datetime64(int(x),'D')) if x!=-2**31 else None for x in maxday]
        summary.to_csv(folder/'security_index.csv',index=False)
        original=json.loads(QA.read_text());expected=original['counts'];qa_checks={key:counts[key]==value for key,value in expected.items() if key in counts}
        if not sample:
            qa_checks['unknown_metadata_symbols']=unknown==original['unknown_metadata_symbols']
            qa_checks['source_securities_with_prices']=int((security_counts>0).sum())==original['securities_with_prices']
        state.update(status='SAMPLE_ONLY' if sample else 'COMPLETE',data_complete=not sample,completed_at=now(),partitions=partition,
             qa_comparison={'applicable':not sample,'checks':qa_checks,'status':'NOT_FULL_SCOPE' if sample else ('PASS' if all(qa_checks.values()) else 'ISSUES')},
             quarantine={'path':str(folder/'quarantine.parquet') if counts['quarantined'] else None,'rows':counts['quarantined'],'unknown_tickers':unknown},
             duplicate_key_status='inherited source QA zero;reader validates requested security;no redundant global sort',
             new_quality_fields={'non_session':counts['non_session'],'missing_availability':counts['missing_availability']},
             output_bytes=sum(x['bytes'] for x in partition),security_index=str(folder/'security_index.csv'))
        update();print(json.dumps({'status':state['status'],'rows':counts['rows'],'mapped':counts['mapped'],'quarantined':counts['quarantined'],'elapsed':state['elapsed_seconds'],'bytes':state['output_bytes']}),flush=True)
    except BaseException:
        for writer in writers.values():writer.close()
        if quarantine_writer:quarantine_writer.close()
        state.update(status='INCOMPLETE_FAILED',data_complete=False,error=traceback.format_exc());update();raise

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--sample',action='store_true');parser.add_argument('--preflight',action='store_true');parser.add_argument('--sample-dir');args=parser.parse_args()
    if args.preflight:print(json.dumps(preflight(),ensure_ascii=False,default=str))
    else:build(args.sample,args.sample_dir)
