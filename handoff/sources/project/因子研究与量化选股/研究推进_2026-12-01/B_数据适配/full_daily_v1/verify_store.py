"""Full-store footer/accounting plus independent complete21-security history readback."""
import hashlib,json,sys
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from daily_store import read_security,load_manifest
OUT=Path(__file__).resolve().parent
STORE=OUT/'store'
ROOT=OUT.parents[3]
checks={}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def check(n,b):assert bool(b),n;checks[n]=True

def main():
 m=load_manifest(STORE);counts=m['counts']
 check('source_accounting',counts['rows']==45635360 and counts['mapped']==45634071 and counts['quarantined']==1289 and counts['rows']==counts['mapped']+counts['quarantined'])
 check('full_source_declared_only_after_completion',m['data_complete'] and m['scope']=='ALL_SOURCE_ROWS' and m['buffered_rows']==0)
 check('same_source_size_mtime',Path(m['source']['path']).stat().st_size==m['source']['bytes'] and Path(m['source']['path']).stat().st_mtime_ns==m['source']['mtime_ns'])
 check('code_bindings_match',all(sha(p)==h for p,h in m['code_sha256'].items()))
 check('original_QA_counts_match',m['qa_comparison']['status']=='PASS' and all(m['qa_comparison']['checks'].values()))
 check('64_bucket_footers',len(m['partitions'])==64 and sum(pq.ParquetFile(x['path']).metadata.num_rows for x in m['partitions'])==counts['mapped'])
 check('new_date_time_quality',counts['non_session']==counts['missing_availability']==0)
 q=pd.read_parquet(STORE/'quarantine.parquet')
 check('quarantine_exact',len(q)==1289 and q.ticker.value_counts().to_dict()=={'BKHA':675,'MACI':614} and q.permaticker.isna().all() and q.quarantine_reason.eq('UNMAPPED_NATIVE_TICKER').all())
 index=pd.read_csv(STORE/'security_index.csv',keep_default_na=False)
 check('security_index_counts',len(index)==21052 and (index.source_rows>0).sum()==21050 and index.source_rows.sum()==counts['mapped'])
 check('source_history_preserved_in_index',min(x for x in index.source_min_date if x)=='1997-12-31' and max(x for x in index.source_max_date if x)=='2026-11-27')
 path=ROOT/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/representative_daily_prices.parquet'
 original=pd.read_parquet(path);original.date=pd.to_datetime(original.date)
 cal=pd.read_csv(m['calendar']['path']);days=pd.to_datetime(cal.session_date).to_numpy(dtype='datetime64[D]').astype('int64');closes=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns').astype('int64').to_numpy()
 rows=[]
 for pid,source in original.groupby('permaticker'):
  actual=read_security(STORE,int(pid),signal_at='2026-12-01T21:00:00Z')
  expected=source.sort_values('date').reset_index(drop=True);actualdates=pd.to_datetime(actual.date)
  check('case_count_'+str(pid),len(actual)==len(expected))
  check('case_dates_'+str(pid),np.array_equal(actualdates.to_numpy(dtype='datetime64[D]'),expected.date.to_numpy(dtype='datetime64[D]')))
  for col in ['open','high','low','close','volume','closeadj','closeunadj']:
   check('case_value_'+str(pid)+'_'+col,np.array_equal(actual[col],expected[col]))
  check('case_ticker_'+str(pid),actual.ticker.equals(expected.ticker))
  positions=np.searchsorted(days,actualdates.to_numpy(dtype='datetime64[D]').astype('int64'),side='right')
  check('case_availability_'+str(pid),np.array_equal(actual.available_at.astype('int64'),closes[positions]))
  rec=index.loc[index.permaticker.eq(pid)].iloc[0]
  check('case_index_count_'+str(pid),len(actual)==rec.source_rows and str(actualdates.min().date())==rec.source_min_date and str(actualdates.max().date())==rec.source_max_date)
  check('case_cross_batch_history_'+str(pid),actual.source_row_id.nunique()==len(actual) and actual.source_row_id.min()//122880 < actual.source_row_id.max()//122880)
  check('case_signal_gate_'+str(pid),actual.available_by_signal.equals(actual.available_at.notna() & actual.available_at.le(pd.Timestamp('2026-12-01T21:00:00Z'))))
  rows.append({'permaticker':int(pid),'ticker':actual.ticker.iloc[0],'rows':len(actual),'min_date':str(actualdates.min().date()),'max_date':str(actualdates.max().date()),'bucket':int(pid)%64,
      'source_first_batch':int(actual.source_row_id.min()//122880),'source_last_batch':int(actual.source_row_id.max()//122880),'status':'PASS'})
 check('all21_case_rows',sum(x['rows'] for x in rows)==94086)
 # Literal NA must remain a mapped source ticker;it is not a null-token.
 na=index.loc[index.ticker.eq('NA')].iloc[0];naquotes=read_security(STORE,int(na.permaticker),columns=['close'])
 check('literal_NA_history',len(naquotes)==na.source_rows and naquotes.ticker.eq('NA').all())
 narrow=read_security(STORE,199059,start='2020-08-01',end='2020-09-04',columns=['close','volume'],signal_at='2020-08-15T00:00:00Z')
 check('date_projection_interface',not narrow.empty and pd.to_datetime(narrow.date).between('2020-08-01','2020-09-04').all() and 'close' in narrow and 'high' not in narrow)
 check('explicit_UTC_example',narrow.loc[pd.to_datetime(narrow.date).eq(pd.Timestamp('2020-08-03')),'available_at'].iloc[0]==pd.Timestamp('2020-08-04T20:00:00Z'))
 check('early_time_not_all_usable',narrow.available_by_signal.any() and not narrow.available_by_signal.all())
 try:read_security(OUT/'sample_store',199059)
 except ValueError:check('sample_reader_blocked',True)
 else:raise AssertionError('sample read allowed')
 check('frozen_prior_deliveries',all(sha(p)==h for p,h in json.loads((OUT/'prior_frozen_bindings.json').read_text()).items()))
 result={'status':'PASS','checks':checks,'total_checks':len(checks),'full_source_rows':counts['rows'],'mapped_rows':counts['mapped'],'quarantined_rows':counts['quarantined'],
   'scope':'full stream accounting/footer and original QA comparison;all source values on21 complete histories independently read back;not redundant full source rescan',
   'case_readback':rows,'additional_literal_NA_rows':len(naquotes),'no_factors_or_labels':True}
 (OUT/'validation.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'status':'PASS','checks':len(checks),'case_rows':sum(x['rows'] for x in rows),'mapped':counts['mapped'],'quarantined':counts['quarantined']}))
if __name__=='__main__':main()
