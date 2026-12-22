"""One resumable projected data-quality scan; never computes factors or returns."""
import json, os, re, hashlib
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
import pandas as pd
import numpy as np
import pyarrow.parquet as pq
from prepare import OUT, BOARD, DATA, write, binding
SAMPLES={'AAPL','MSFT','NVDA','KHC','GOOG','GOOGL','BABA'}
MISSING={'','nan','NaN','None','null','NULL'}
def atomic(p,obj):
 tmp=p.with_suffix('.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False,allow_nan=False));tmp.replace(p)
def stats(s):
 raw=s.fillna('').astype(str);missing=raw.isin(MISSING);v=pd.to_numeric(raw,errors='coerce');finite=np.isfinite(v)
 good=v[finite]
 return {'rows':len(s),'missing':int(missing.sum()),'parse_failure':int((~missing & v.isna()).sum()),'nonfinite':int((v.notna() & ~finite).sum()),'valid':int(finite.sum()),'zero':int((finite & v.eq(0)).sum()),'negative':int((finite & v.lt(0)).sum()),'min':float(good.min()) if len(good) else None,'max':float(good.max()) if len(good) else None}
def main():
 spec=json.loads((OUT/'source_footers.json').read_text());planhash=binding(OUT/'scan_plan.json')['sha256'];parts=OUT/'scan_parts';parts.mkdir(exist_ok=True)
 keys={'ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated'}
 for table in ['fundamentals','holdings_ticker']:
  meta=spec[table];p=Path(meta['path']);pf=pq.ParquetFile(p)
  if (p.stat().st_size,p.stat().st_mtime_ns,pf.metadata.num_rows)!=(meta['bytes'],meta['mtime_ns'],meta['rows']):raise ValueError('source changed')
  for i in range(pf.num_row_groups):
   target=parts/f'{table}_{i:03}.json'
   if target.exists():
    if json.loads(target.read_text())['plan_sha256']!=planhash:raise ValueError('checkpoint plan mismatch')
    continue
   frame=pf.read_row_group(i,columns=meta['projected_columns']).to_pandas()
   result={'table':table,'row_group':i,'rows':len(frame),'plan_sha256':planhash,'coverage':[],'structure':{},'tickers':{},'samples':[]}
   nums=[c for c in frame if c not in keys]
   if table=='fundamentals':
    dates=pd.to_datetime(frame.date,errors='coerce');reports=pd.to_datetime(frame.reportperiod,errors='coerce');ar=frame.dimension.str.startswith('AR');mr=frame.dimension.str.startswith('MR')
    result['structure']={'invalid_date':int(dates.isna().sum()),'invalid_reportperiod':int(reports.isna().sum()),'AR_date_before_period':int((ar & dates.lt(reports)).sum()),'MR_date_not_period':int((mr & dates.ne(reports)).sum()),'AR_filing_lag_gt548_days':int((ar & (dates-reports).dt.days.gt(548)).sum()),'invalid_dimension':int((~frame.dimension.isin(['ARY','ARQ','ART','MRY','MRQ','MRT'])).sum()),'invalid_fiscal_token':int((~frame.fiscalperiod.str.fullmatch(r'\d{4}-(FY|Q[1-4])',na=False)).sum())}
    frame['_year']=frame.reportperiod.str[:4]
    for (dim,year),g in frame.groupby(['dimension','_year'],dropna=False):
     for c in nums:result['coverage'].append({'dimension':dim,'year':year,'field':c,**stats(g[c])})
    for (ticker,dim),g in frame.groupby(['ticker','dimension']):
     result['tickers'][ticker+'|'+dim]={'rows':len(g),'reportperiod_min':g.reportperiod.min(),'reportperiod_max':g.reportperiod.max(),'filing_date_min':g.date.min(),'filing_date_max':g.date.max()}
    result['samples']=frame.loc[frame.ticker.isin(SAMPLES)].drop(columns='_year').fillna('').to_dict('records')
   else:
    for year,g in frame.groupby(frame.date.str[:4]):
     for c in nums:result['coverage'].append({'dimension':'holdings_ticker','year':year,'field':c,**stats(g[c])})
    result['structure']={'non_quarter_end_dates':int((~pd.to_datetime(frame.date).dt.is_quarter_end).sum())}
    result['samples']=frame.loc[frame.ticker.isin(SAMPLES)].fillna('').to_dict('records')
   atomic(target,result);print(f'{table} row_group={i+1}/{pf.num_row_groups} rows={len(frame)}',flush=True)
 allparts=[json.loads(p.read_text()) for p in sorted(parts.glob('*.json'))]
 coverage={};structure={};tickers={};samples={t:[] for t in ['fundamentals','holdings_ticker']}
 for item in allparts:
  t=item['table'];samples[t]+=item['samples'];structure.setdefault(t,Counter()).update(item['structure'])
  for key,v in item['tickers'].items():
   if key not in tickers:tickers[key]=v.copy()
   else:
    tickers[key]['rows']+=v['rows']
    for n in ['reportperiod','filing_date']:
     tickers[key][n+'_min']=min(tickers[key][n+'_min'],v[n+'_min']);tickers[key][n+'_max']=max(tickers[key][n+'_max'],v[n+'_max'])
  for row in item['coverage']:
   key=(t,row['dimension'],row['year'],row['field'])
   if key not in coverage:coverage[key]={'table':t,**row}
   else:
    old=coverage[key]
    for n in ['rows','missing','parse_failure','nonfinite','valid','zero','negative']:old[n]+=row[n]
    for n,func in [('min',min),('max',max)]:
     vals=[x for x in [old[n],row[n]] if x is not None];old[n]=func(vals) if vals else None
 pd.DataFrame(coverage.values()).sort_values(['table','dimension','year','field']).to_csv(OUT/'financial_coverage.csv',index=False)
 pd.DataFrame([{'ticker':k.split('|')[0],'dimension':k.split('|')[1],**v} for k,v in tickers.items()]).sort_values(['ticker','dimension']).to_csv(OUT/'financial_ticker_coverage.csv',index=False)
 write('real_boundary_samples.json',samples);write('structural_checks.json',{t:dict(c) for t,c in structure.items()})
 write('scan_receipt.json',{'status':'COMPLETE_PROJECTED_QC_ONLY','completed_at_utc':datetime.now(timezone.utc).isoformat(),'pid':os.getpid(),'plan_sha256':planhash,'rows_by_table':{t:sum(x['rows'] for x in allparts if x['table']==t) for t in samples},'row_groups':len(allparts),'source':spec,'command':'.venv-qlib/bin/python -B <D5>/scan.py','checkpoints_recoverable':True})
if __name__=='__main__':main()
