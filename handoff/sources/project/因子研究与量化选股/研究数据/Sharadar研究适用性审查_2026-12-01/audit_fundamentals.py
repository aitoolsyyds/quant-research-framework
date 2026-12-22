"""Full-key/dimension checks and native ARY inputs;no growth factor calculated."""
import csv,gzip,json,time,zipfile
from collections import Counter
from datetime import date,datetime
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent;SRC=ROOT.parent/'Sharadar全历史_2026-12-01'

def main():
    start=time.time()
    from build_source_map import table
    master=[r for r in table('tickers') if r['table']=='fundamentals']
    symbols=[r['ticker'] for r in master];perms=np.array([int(r['permaticker']) for r in master],dtype=np.int64)
    currencies=pa.array([r['currency'] for r in master]);look=pa.array(symbols)
    dims=['ARQ','ARY','ART','MRQ','MRY','MRT'];dimlook=pa.array(dims)
    calpath=ROOT.parent/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
    with gzip.open(calpath,'rt') as f:calendar=list(csv.DictReader(f))
    caldays=np.array([(date.fromisoformat(r['session_date'])-date(1970,1,1)).days for r in calendar])
    closes=pa.array([datetime.fromisoformat(r['close']) for r in calendar],type=pa.timestamp('us',tz='UTC'))
    counts=Counter();bydim=Counter();unknown=Counter();keys=[];ary_count=0;case_count=0;writer=casewriter=None
    columns=['ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated','assets','fxusd','sharesbas','sharefactor','price']
    types={c:pa.string() for c in ['ticker','dimension','fiscalperiod']}
    types.update({c:pa.date32() for c in ['calendardate','date','reportperiod','lastupdated']})
    types.update({c:pa.float64() for c in ['assets','fxusd','sharesbas','sharefactor','price']})
    case_symbols=pa.array(['AAPL','MSFT','KHC','ACET','ACETQ','ACT','GOOGL','LQDA','ATVI','CERT','AVBP'])
    with zipfile.ZipFile(SRC/'raw/fundamentals.zip') as z,z.open('fundamentals.csv') as stream:
        reader=pacsv.open_csv(stream,read_options=pacsv.ReadOptions(block_size=8*1024**2,use_threads=False),
             convert_options=pacsv.ConvertOptions(include_columns=columns,column_types=types,null_values=['','N/A','NA','NaN','null'],strings_can_be_null=False))
        raw_ids={s:i for i,s in enumerate(symbols)}
        for batch in reader:
            t=pa.Table.from_batches([batch]);n=t.num_rows;counts['rows']+=n
            ix=pc.fill_null(pc.index_in(t['ticker'],value_set=look),-1).to_numpy().astype(np.int64)
            di=pc.fill_null(pc.index_in(t['dimension'],value_set=dimlook),-1).to_numpy().astype(np.int64)
            ds=pc.fill_null(pc.cast(t['date'],pa.int32()),-2**31).to_numpy().astype(np.int64)
            rp=pc.fill_null(pc.cast(t['reportperiod'],pa.int32()),-2**31).to_numpy().astype(np.int64)
            valid=(di>=0)&(ds>=-32768)&(ds<=32767)&(rp>=-32768)&(rp<=32767)
            counts['invalid_source_primary_key_rows']+=int((~valid).sum())
            counts['direct_metadata_unmatched_rows']+=int((ix<0).sum())
            keyix=ix.copy()
            if not (ix>=0).all():
                syms=t['ticker'].to_pylist()
                for i in np.nonzero(ix<0)[0]:
                    unknown[syms[i]]+=1;raw_ids.setdefault(syms[i],len(raw_ids));keyix[i]=raw_ids[syms[i]]
            # Exact collision-free packing within explicit validated date bounds.
            keys.append(((keyix[valid]*6+di[valid])<<32)+((ds[valid]&65535)<<16)+(rp[valid]&65535))
            ar=(di>=0)&(di<=2);mr=(di>=3)
            counts['AR_date_before_reportperiod']+=int((ar&(ds<rp)).sum())
            counts['MR_date_not_reportperiod']+=int((mr&(ds!=rp)).sum())
            for i,name in enumerate(dims):bydim[name]+=int((di==i).sum())
            a=t['assets'].to_numpy(zero_copy_only=False)
            counts['null_or_nonfinite_assets']+=int((~np.isfinite(a)).sum());counts['negative_assets']+=int((np.isfinite(a)&(a<0)).sum());counts['zero_assets']+=int((np.isfinite(a)&(a==0)).sum())
            ids=np.zeros(n,dtype=np.int64);ids[ix>=0]=perms[ix[ix>=0]]
            t=t.append_column('permaticker',pa.array(ids,mask=ix<0,type=pa.int64()))
            currency_index=pa.array(np.where(ix>=0,ix,0),mask=ix<0,type=pa.int64())
            t=t.append_column('currency_metadata_at_snapshot',pc.take(currencies,currency_index))
            for extra,label in [(0,'available_after_close_utc'),(1,'available_plus1_session_close_utc'),(2,'available_plus2_session_close_utc')]:
                ci=np.searchsorted(caldays,ds,side='right')+extra;ok=(ci>=0)&(ci<len(calendar))&(ds!=-2**31)
                t=t.append_column(label,pc.take(closes,pa.array(np.where(ok,ci,0),mask=~ok,type=pa.int64())))
            if writer is None:
                writer=pq.ParquetWriter(ROOT/'derived/ARY_native_inputs.parquet',t.schema,compression='zstd')
                casewriter=pq.ParquetWriter(ROOT/'derived/representative_fundamental_versions.parquet',t.schema,compression='zstd')
            upper=pa.scalar(date(2025,12,31),type=pa.date32())
            # Preserve all pre-study annual history:Jan2010 can require FY2007
            # as denominator whileFY2008 is the latest actually disclosed year.
            sel=pc.and_(pc.equal(t['dimension'],pa.scalar('ARY')),pc.less_equal(t['reportperiod'],upper))
            annual=t.filter(sel);writer.write_table(annual);ary_count+=annual.num_rows
            c=t.filter(pc.is_in(t['ticker'],value_set=case_symbols));casewriter.write_table(c);case_count+=c.num_rows
            if counts['rows']//500000!=(counts['rows']-n)//500000:print('fundamental rows',counts['rows'],'elapsed',round(time.time()-start,1),flush=True)
    for w in [writer,casewriter]:
        if w:w.close()
    packed=np.concatenate(keys);keys.clear();unique,dups=np.unique(packed,return_counts=True)
    result=dict(counts=dict(counts),dimension_counts=dict(bydim),duplicate_primary_key_groups=int((dups>1).sum()),duplicate_extra_rows=int((dups[dups>1]-1).sum()),
       unknown_fundamental_metadata_symbols=dict(unknown),native_ARY_input_rows=ary_count,case_version_rows=case_count,
       availability_assumption='Primary: after close of first exchange session strictly after AR filing-date d. Plus1/2session sensitivities fixed before outcome review. This is NOT a measured API delivery timestamp.',
       annual_pair_rule='Framework must require consecutive actual fiscal annual periods andconsistent currency/issuer lineage;not nearestrow or blanket12month stale carry.',
       quote_currency_warning='Functional currency is metadata snapshot;recordfxusd andcurrency changes must be reviewed;no automatic AssetsUSD conversion.',
       elapsed_seconds=round(time.time()-start,2))
    (ROOT/'derived/full_fundamental_quality_summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
