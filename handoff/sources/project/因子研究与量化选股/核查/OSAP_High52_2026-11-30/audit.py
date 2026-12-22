"""Small real-data High52 audit; run with project .venv-qlib/bin/python.
OSAP formula reference: CrossSection v2.1.0 Signals/pyCode/Predictors/High52.py.
No CRSP credentials required. Yahoo responses retained locally for reproducibility.
"""
import io,json,hashlib,datetime,struct
from pathlib import Path
import requests
import pandas as pd
import pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent
BASE='https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/Data-Release-2026.10/'
URL=BASE+'Firm%20Level%20Characteristics/Predictors.parquet'
STOCKS={'AAPL':14593,'MSFT':10107,'IBM':12490}
MONTHS=[202003,202008,202009,202012]
session=requests.Session(); session.headers['User-Agent']='Mozilla/5.0'
manifest={'retrieved_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'sources':{},'sample':STOCKS,'months':MONTHS}
def save(name,data,url):
 (OUT/name).write_bytes(data)
 manifest['sources'][name]={'url':url,'sha256':hashlib.sha256(data).hexdigest(),'bytes':len(data)}
def fetch(url):
 r=session.get(url,timeout=90);r.raise_for_status();return r
class Remote(io.RawIOBase):
 def __init__(self,url):
  self.url=url;self.pos=0;self.transferred=0
  r=session.get(url,headers={'Range':'bytes=-8'},timeout=90);r.raise_for_status()
  self.size=int(r.headers['Content-Range'].split('/')[-1])
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.pos
 def seek(self,offset,whence=0):
  self.pos=offset if whence==0 else self.pos+offset if whence==1 else self.size+offset
  return self.pos
 def read(self,n=-1):
  end=self.size if n<0 else min(self.size,self.pos+n)
  if end<=self.pos:return b''
  r=session.get(self.url,headers={'Range':f'bytes={self.pos}-{end-1}'},timeout=120)
  r.raise_for_status()
  assert r.status_code==206,(r.status_code,len(r.content))
  assert r.headers['Content-Range'].startswith(f'bytes {self.pos}-{end-1}/'),r.headers
  data=r.content;self.pos=end;self.transferred+=len(data);return data
api=fetch('https://huggingface.co/api/datasets/OpenSourceAP/CrossSection/revision/Data-Release-2026.10').json()
manifest['hf_revision_sha']=api['sha']
# Freeze content-addressed revision rather than mutable branch name.
URL=URL.replace('/Data-Release-2026.10/','/'+api['sha']+'/')
remote=Remote(URL);pf=pq.ParquetFile(remote);ix=pf.schema.names.index('permno')
groups=[]
for i in range(pf.num_row_groups):
 stat=pf.metadata.row_group(i).column(ix).statistics
 if any(stat.min<=p<=stat.max for p in STOCKS.values()):groups.append(i)
raw=pf.read_row_groups(groups,columns=['permno','yyyymm','High52']).to_pandas()
osap=raw[raw.permno.isin(STOCKS.values()) & raw.yyyymm.isin(MONTHS)].sort_values(['permno','yyyymm'])
assert len(osap)==12 and not osap.duplicated(['permno','yyyymm']).any()
save('osap_sample.csv',osap.to_csv(index=False).encode(),URL)
manifest['parquet_access']={'total_rows':pf.metadata.num_rows,'row_groups_read':groups,'bytes_transferred':remote.transferred,'file_size':remote.size}
codeurl='https://raw.githubusercontent.com/OpenSourceAP/CrossSection/v2.1.0/Signals/pyCode/Predictors/High52.py'
save('High52_upstream.py',fetch(codeurl).content,codeurl)
rows=[]
for ticker,permno in STOCKS.items():
 url=f'https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?period1=1546300800&period2=1609459200&interval=1d&events=div%2Csplits'
 name=f'{ticker}_yahoo.json'
 body=(OUT/name).read_bytes() if (OUT/name).exists() else fetch(url).content
 save(name,body,url)
 result=json.loads(body)['chart']['result'][0];quote=result['indicators']['quote'][0]
 daily=pd.DataFrame(quote);daily['adjclose']=result['indicators']['adjclose'][0]['adjclose']
 daily['date']=pd.to_datetime(result['timestamp'],unit='s',utc=True).tz_convert('America/New_York').strftime('%Y-%m-%d')
 assert not daily.date.duplicated().any()
 daily=daily.set_index(pd.to_datetime(daily.date)).sort_index()
 assert daily.close.notna().all()
 save(f'{ticker}_daily.csv',daily.to_csv(index=False).encode(),url)
 for month in MONTHS:
  end=pd.Period(str(month),freq='M');start=(end-11).start_time
  window=daily.loc[start:end.end_time];current=window.loc[end.start_time:]
  assert len(current)>0
  close=float(current.close.iloc[-1]);maxclose=float(window.close.max())
  value=close/maxclose; published=float(osap.loc[(osap.permno==permno)&(osap.yyyymm==month),'High52'].iloc[0])
  divvalue=float(current.adjclose.iloc[-1]/window.adjclose.max())
  # Deliberately different definitions diagnose dividends / intraday high / fixed252 window.
  highvalue=close/float(window.high.max())
  trailing=daily.loc[:end.end_time].tail(252)
  rows.append(dict(ticker=ticker,permno=permno,yyyymm=month,window_start=str(start.date()),actual_first_date=str(window.index[0].date()),monthend=str(current.index[-1].date()),n_daily=len(window),last_close=close,max_close=maxclose,max_date=str(window.close.idxmax().date()),recomputed=value,osap=published,difference=value-published,absolute_difference=abs(value-published),dividend_adjusted_variant=divvalue,intraday_high_variant=highvalue,trailing252_variant=close/float(trailing.close.max()),within_1e_6=abs(value-published)<=1e-6))
action_name='IBM_2021_corporate_action.json'
action_url='https://query1.finance.yahoo.com/v8/finance/chart/IBM?period1=1635724800&period2=1636502400&interval=1d&events=div%2Csplits'
if (OUT/action_name).exists():
 action_body=(OUT/action_name).read_bytes()
else:
 action_body=json.dumps({'source_url':action_url,'response':fetch(action_url).json()},indent=2).encode()
save(action_name,action_body,action_url)
action=json.loads(action_body)['response']['chart']['result'][0]['events']['splits']
ibm_scale=next(iter(action.values()))['numerator']/next(iter(action.values()))['denominator']
apple_result=json.loads((OUT/'AAPL_yahoo.json').read_bytes())['chart']['result'][0]
apple_split=next(iter(apple_result['events']['splits'].values()))
apple_scale=apple_split['numerator']/apple_split['denominator']
comparison=pd.DataFrame(rows)
# Independent precision diagnostic: restore original cent ticks before ratios.
# AAPL Mar2020 precedes 4:1 split; IBM Yahoo applies constant 1046:1000
# corporate-action normalization to all sampled 2019-2020 prices.
def cents_ratio(r):
 factor=ibm_scale if r.ticker=='IBM' else apple_scale if r.ticker=='AAPL' and r.yyyymm==202003 else 1.0
 return round(r.last_close*factor,2)/round(r.max_close*factor,2)
comparison['cent_tick_diagnostic']=comparison.apply(cents_ratio,axis=1)
comparison['cent_tick_residual']=comparison.cent_tick_diagnostic-comparison.osap

save('comparison.csv',comparison.to_csv(index=False,float_format='%.12g').encode(),'local calculation audit.py')
(OUT/'manifest.json').write_text(json.dumps(manifest,indent=2,ensure_ascii=False))
print(comparison.to_string(index=False));print(json.dumps(manifest['parquet_access']))
