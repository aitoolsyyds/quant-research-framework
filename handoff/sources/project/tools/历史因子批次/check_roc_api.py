import sys, json
from pathlib import Path
sys.path.insert(0,'tools/历史因子批次')
import 计划 as p
p.verify_plan_files()
paths={k:Path(v['path']) for k,v in p.load(p.PLAN/'公共输入候选索引.json').items()}
import pyarrow.parquet as pq
import pandas as pd,zipfile,collections,pyarrow as pa,pyarrow.compute as pc,pyarrow.csv as ac
from daily_scope import pinned
from roc_history import OUT
out=Path(sys.argv[1]);p.require_external_output(out)
master=pd.read_csv(paths['security'],dtype=str,keep_default_na=False).set_index("security_id")
symbols=pd.read_csv(out/'tickers.zip',dtype=str,keep_default_na=False)
live=symbols[symbols.table=='stocks'].set_index("permaticker")
assert live.index.is_unique and live.ticker.is_unique
gaps=[]
for item in p.load(OUT/'汇总.json')['months']:
 t=pq.read_table(pinned(item),columns=['security_id','observation_date','lag_day','lag_source_row_id','current_source_row_id','numerical_status'])
 gaps.append(t.filter(pc.equal(t["numerical_status"],"MISSING_REQUIRED_ENDPOINT")).to_pandas())
g=pd.concat(gaps,ignore_index=True)
assert len(g)==19526 and g.lag_source_row_id.isna().all()
g=g.join(master[['ticker','permaticker','firstpricedate','lastpricedate']],on='security_id')
g=g.join(live[['ticker','firstpricedate','lastpricedate']].add_prefix('api_'),on='permaticker')
print('unmatched',g.api_ticker.isna().sum(),'renamed', (g.api_ticker!=g.ticker).sum())
for prefix in ('','api_'):
 for day in ('lag_day','observation_date'):
  z=g if day=='lag_day' else g[g.current_source_row_id.isna()]
  print(prefix,day,'before',sum(z[day]<z[prefix+'firstpricedate']),'after',sum(z[day]>z[prefix+'lastpricedate']))
print(g[['ticker','api_ticker','observation_date','lag_day','firstpricedate']].head(3).to_string(index=False))

from roc_trial import commit
import numpy as np
tickers=sorted(set(g.ticker)|set(g.api_ticker.dropna())|{"MACI","BKHA"})
ticker_set=pa.array(tickers)
requested={(ticker,d) for row in g.itertuples() for ticker in (row.api_ticker,row.ticker)
           for d in (row.observation_date,row.lag_day) if isinstance(ticker,str)}
found={}
extra=collections.Counter()
n=0
start,end='9999',''
with zipfile.ZipFile(out/'stocks.zip') as z, z.open('stocks.csv') as stream:
 reader=ac.open_csv(stream,read_options=ac.ReadOptions(block_size=8*1024**2),
                    convert_options=ac.ConvertOptions(include_columns=['ticker','date','close'],
                    column_types={'ticker':pa.string(),'date':pa.string(),'close':pa.float64()}))
 for batch in reader:
  n+=len(batch)
  t,d,cl=batch.columns
  start=min(start,pc.min(d).as_py())
  end=max(end,pc.max(d).as_py())
  mask=pc.is_in(t,value_set=ticker_set)
  subset=batch.filter(mask)
  for ticker,day,price in zip(*(c.to_pylist() for c in subset.columns)):
   if ticker in ('MACI','BKHA'):extra[ticker]+=1
   k=(ticker,day)
   if k in requested:
    assert k not in found,k
    found[k]=price
print(n,start,end,extra,flush=True)
for side,field in [('lag','lag_day'),('current','observation_date')]:
 for pre,tcol in [('api_','api_ticker'),('old_symbol_','ticker')]:
  g[pre+side]=[found.get((t,d)) for t,d in zip(g[tcol],g[field])]
g['resolved']=g.api_lag.notna() & g.api_current.notna()
g['reason']=np.select([g.api_ticker.isna(),g.resolved,g.lag_day<g.api_firstpricedate,
                      g.lag_day>g.api_lastpricedate],['ID_NOT_FOUND','BOTH_PRICES_FOUND','BEFORE_FIRST_PRICE','AFTER_LAST_PRICE'],default='IN_RANGE_GAP')
print(g.groupby(['reason',g.api_lag.notna(),g.api_current.notna()]).size())
print('old symbol hits',g.old_symbol_lag.notna().sum())
print(g[g.resolved][['ticker','api_ticker','permaticker','observation_date','lag_day']].head())
print(g[g.reason=='IN_RANGE_GAP'].ticker.value_counts().head())
result=dict(source='https://api.sharadar.com/v1.0/data/stocks',years='full',start=start,end=end,rows=n,extra=dict(extra),
            gap_count=len(g),by_reason={k:int(v) for k,v in g.reason.value_counts().items()},
            sha256={f.name:p.digest(f) for f in (out/'stocks.zip',out/'tickers.zip',out/'actions.zip')},roc_summary_sha256=p.digest(OUT/'汇总.json'))
dest=out/'ROC缺口逐条核对.parquet'
p.require_external_output(dest)
table=pa.Table.from_pandas(g,preserve_index=False)
if not dest.exists():pq.write_table(table,dest,compression='zstd')
assert pq.read_table(dest).equals(table)
result['result_sha256']=p.digest(dest)
commit(out/'API全历史核对.json',result)

