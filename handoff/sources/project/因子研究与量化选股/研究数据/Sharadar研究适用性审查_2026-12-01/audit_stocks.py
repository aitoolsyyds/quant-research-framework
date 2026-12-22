"""Streaming full-key/field QA and exact calendar-boundary inputs;no factor test."""
import csv,gzip,json,time,zipfile
from collections import Counter
from datetime import date
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
SRC=ROOT.parent/'Sharadar全历史_2026-12-01'

def main():
    start=time.time()
    with (ROOT/'derived/security_master_native.csv').open() as f:master=list(csv.DictReader(f))
    symbols=[r['ticker'] for r in master];perms=np.array([int(r['permaticker']) for r in master],dtype=np.int64)
    look=pa.array(symbols);n=len(symbols)
    cal=ROOT.parent/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
    months={}
    with gzip.open(cal,'rt') as f:
        for r in csv.DictReader(f):
            if '2008-01-01'<=r['session_date']<='2026-12-31':months.setdefault(r['session_date'][:7],[]).append(r['session_date'])
    wanted=sorted({d for ds in months.values() for d in [min(ds),max(ds)]})
    wanted_arrow=pa.array([date.fromisoformat(d) for d in wanted],type=pa.date32())
    case_symbols=['AAPL','MSFT','ACET','ACETQ','ACT','GOOG','GOOGL','ATVI','BBBYQ','KHC','AEP','PLTR','CERT','AVBP','LQDA','CELG','ABMD','XLNX','ALXN','CTXS','SPLK']
    writer=None;cases=None;issues=None
    global_counts=Counter();rows_per=np.zeros(n,dtype=np.int64);min_day=np.full(n,2**31-1,dtype=np.int64);max_day=np.full(n,-2**31,dtype=np.int64)
    bad_per={k:np.zeros(n,dtype=np.int64) for k in ['open','high','low','close','closeadj','closeunadj','volume','ohlc_order','zero_volume']}
    keys=[];unknown={};unknown_counts=Counter();boundary_count=case_count=issue_count=0;fields=None
    source=SRC/'raw/stocks.zip'
    columns=['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated']
    types={x:pa.float64() for x in ['open','high','low','close','volume','closeadj','closeunadj']}
    types.update(ticker=pa.string(),date=pa.date32(),lastupdated=pa.date32())
    with zipfile.ZipFile(source) as z,z.open('stocks.csv') as stream:
        reader=pacsv.open_csv(stream,read_options=pacsv.ReadOptions(block_size=8*1024**2,use_threads=False),
            convert_options=pacsv.ConvertOptions(include_columns=columns,column_types=types,null_values=['','N/A','NA','NaN','null'],strings_can_be_null=False))
        for batch in reader:
            tab=pa.Table.from_batches([batch]);size=tab.num_rows;global_counts['rows']+=size
            idx=pc.fill_null(pc.index_in(tab['ticker'],value_set=look),-1).to_numpy().astype(np.int64)
            days=pc.fill_null(pc.cast(tab['date'],pa.int32()),-2**31).to_numpy().astype(np.int64)
            known=idx>=0;keyidx=idx.copy()
            if not known.all():
                strings=tab['ticker'].to_pylist()
                for i in np.nonzero(~known)[0]:
                    sym=strings[i];unknown.setdefault(sym,n+len(unknown));keyidx[i]=unknown[sym];unknown_counts[sym]+=1
            rows_per+=np.bincount(idx[known],minlength=n)
            np.minimum.at(min_day,idx[known],days[known]);np.maximum.at(max_day,idx[known],days[known])
            keys.append((keyidx<<32)+(days&0xffffffff))
            vals={x:tab[x].to_numpy(zero_copy_only=False) for x in types if x not in ['ticker','date','lastupdated']}
            bad={x:(~np.isfinite(v))|(v<0 if x=='volume' else v<=0) for x,v in vals.items()}
            o,h,l,c=[vals[x] for x in ['open','high','low','close']]
            numeric=np.isfinite(o)&np.isfinite(h)&np.isfinite(l)&np.isfinite(c)
            bad['ohlc_order']=numeric&((h<l)|(h<o)|(h<c)|(l>o)|(l>c))
            bad['zero_volume']=np.isfinite(vals['volume'])&(vals['volume']==0)
            flags=np.zeros(size,dtype=np.uint16)
            for bit,name in enumerate(['open','high','low','close','volume','closeadj','closeunadj','ohlc_order']):flags|=(bad[name].astype(np.uint16)<<bit)
            for name,mask in bad.items():
                global_counts['bad_'+name if name!='zero_volume' else name]+=int(mask.sum())
                bad_per[name]+=np.bincount(idx[known&mask],minlength=n)
            mapped=np.zeros(size,dtype=np.int64);mapped[known]=perms[idx[known]]
            tab=tab.append_column('permaticker',pa.array(mapped,mask=~known,type=pa.int64())).append_column('field_issue_mask',pa.array(flags)).append_column('zero_volume',pa.array(bad['zero_volume']))
            if writer is None:
                fields=tab.schema
                writer=pq.ParquetWriter(ROOT/'derived/prices_month_boundaries.parquet',fields,compression='zstd')
                cases=pq.ParquetWriter(ROOT/'derived/representative_daily_prices.parquet',fields,compression='zstd')
                issues=pq.ParquetWriter(ROOT/'derived/price_field_exceptions.parquet',fields,compression='zstd')
            boundary=tab.filter(pc.is_in(tab['date'],value_set=wanted_arrow));writer.write_table(boundary);boundary_count+=boundary.num_rows
            case=tab.filter(pc.is_in(tab['ticker'],value_set=pa.array(case_symbols)));cases.write_table(case);case_count+=case.num_rows
            issue=tab.filter(pa.array(flags!=0));issues.write_table(issue);issue_count+=issue.num_rows
            if global_counts['rows']//5000000!=(global_counts['rows']-size)//5000000:
                print('stocks rows',global_counts['rows'],'elapsed',round(time.time()-start,1),flush=True)
    for w in [writer,cases,issues]:
        if w:w.close()
    allkeys=np.concatenate(keys);keys.clear();unique,counts=np.unique(allkeys,return_counts=True)
    duplicate=counts>1
    duplicates=[]
    for k,count in zip(unique[duplicate],counts[duplicate]):
        ix=int(k)>>32;d=int(k)&0xffffffff
        duplicates.append(dict(ticker=symbols[ix] if ix<n else next(t for t,j in unknown.items() if j==ix),date=str(np.datetime64(d,'D')),rows=int(count)))
    (ROOT/'derived/price_duplicate_keys.json').write_text(json.dumps(duplicates,indent=2)+'\n')
    rows=[]
    for i,r in enumerate(master):
        rows.append(dict(ticker=r['ticker'],permaticker=r['permaticker'],rows=int(rows_per[i]),
             first_date=str(np.datetime64(int(min_day[i]),'D')) if rows_per[i] else '',
             last_date=str(np.datetime64(int(max_day[i]),'D')) if rows_per[i] else '',
             **{('bad_'+k if k!='zero_volume' else k):int(v[i]) for k,v in bad_per.items()},
             quote_basis='split-adjusted OHLCV;closeadj additionally cash dividends/spinoffs;closeunadj nominal close',
             identity_status='NATIVE_TICKERS_STOCKS_TABLE_PERMATICKER_JOIN'))
    with (ROOT/'derived/price_security_quality.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    result=dict(counts=dict(global_counts),duplicate_key_groups=len(duplicates),duplicate_extra_rows=int((counts[duplicate]-1).sum()),
                unknown_metadata_symbols=dict(unknown_counts),metadata_securities=n,securities_with_prices=int((rows_per>0).sum()),
                monthly_calendar_boundary_rows=boundary_count,case_daily_rows=case_count,exception_rows=issue_count,
                boundary_months=len(months),calendar_source=str(cal.resolve()),
                exception_bit_positions=['open','high','low','close','volume','closeadj','closeunadj','ohlc_order'],
                rule='Field-specific exceptions do not uniformly block unrelated uses;zero volume retained separately;no price/label fill.',
                elapsed_seconds=round(time.time()-start,2))
    (ROOT/'derived/full_price_quality_summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
