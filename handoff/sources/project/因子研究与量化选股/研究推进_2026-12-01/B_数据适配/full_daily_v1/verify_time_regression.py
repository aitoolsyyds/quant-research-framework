"""Independent actual-calendar timestamp audit of all derived output rows,no stocks rescan."""
import hashlib,json,sys,time
from pathlib import Path
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from daily_store import read_security
from build_daily import atomic,CAL
OUT=Path(__file__).resolve().parent
sys.dont_write_bytecode=True
sys.path.insert(0,str(OUT.parents[3]/'因子研究与量化选股/研究框架'))
from sharadar_adapter import available_after
start=time.time();m=json.loads((OUT/'store/manifest.json').read_text());checks={}
def check(n,b):assert bool(b),n;checks[n]=True
check('incomplete_during_time_acceptance',m['status']=='INCOMPLETE_TIME_REGRESSION' and not m['data_complete'])
try:read_security(OUT/'store',199059)
except ValueError:check('public_consumer_blocked_during_audit',True)
else:raise AssertionError('public reader allowed before timestamp acceptance')
cal=pd.read_csv(CAL).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
lookupdates=pa.array(cal.session_date.dt.date.tolist(),type=pa.date32())
trueclose=pa.array(cal.close_at.tolist(),type=pa.timestamp('ns','UTC'))
# This existing independent helper carries Timestamp objects,not epoch-int resolution assumptions.
trueavailable=pa.array([None if pd.isna(x) else x for x in available_after(cal.session_date,cal)],type=pa.timestamp('ns','UTC'))
sample=OUT/'corrected_sample_store';repaired=OUT/'sample_store'
files=sorted(sample.glob('bucket_*.parquet'))+list(sample.glob('quarantine.parquet'));sample_rows=0
for path in files:
 fresh=pq.read_table(path);old=pq.read_table(repaired/path.name)
 check('fresh_vs_repaired_'+path.name,fresh.equals(old));sample_rows+=len(fresh)
check('fresh_corrected_sample_rows',sample_rows==122880)
rows=0;minyear=9999;maxyear=0
for path in sorted((OUT/'store').glob('bucket_*.parquet'))+list((OUT/'store').glob('quarantine.parquet')):
 for batch in pq.ParquetFile(path).iter_batches(batch_size=131072,columns=['date','bar_close_at','available_at']):
  table=pa.Table.from_batches([batch]);ix=pc.index_in(table['date'],value_set=lookupdates)
  assert pc.sum(pc.cast(pc.is_null(ix),pa.int64())).as_py()==0
  expectedclose=pc.take(trueclose,ix);expectedavailable=pc.take(trueavailable,ix)
  assert pc.all(pc.equal(table['bar_close_at'],expectedclose)).as_py()
  assert pc.all(pc.equal(table['available_at'],expectedavailable)).as_py()
  assert pc.all(pc.greater(table['available_at'],table['bar_close_at'])).as_py()
  years=pc.year(table['bar_close_at']);minyear=min(minyear,pc.min(years).as_py());maxyear=max(maxyear,pc.max(years).as_py())
  rows+=len(table)
check('all_output_time_rows',rows==45635360)
check('all_session_closes_equal_actual_calendar',True)
check('all_available_equal_independent_available_after',True)
check('all_available_strictly_after_observation',True)
check('no_epoch1970',minyear==1997 and maxyear==2026)
# Explicit before/exactly-at/after availability gate at a real session.
example=pq.read_table(OUT/'store'/f'bucket_{199059%64:02d}.parquet',filters=[('permaticker','=',199059),('date','=',pd.Timestamp('2020-08-03').date())],columns=['available_at','bar_close_at']).to_pandas()
point=example.available_at.iloc[0]
check('explicit_correct_UTC_date',point==pd.Timestamp('2020-08-04T20:00:00Z') and example.bar_close_at.iloc[0]==pd.Timestamp('2020-08-03T20:00:00Z'))
check('before_availability_blocked',not point<=pd.Timestamp('2020-08-04T19:59:59Z'))
check('exact_availability_allowed',point<=pd.Timestamp('2020-08-04T20:00:00Z'))
check('after_availability_allowed',point<=pd.Timestamp('2020-08-04T20:00:01Z'))
check('prior_deliveries_frozen',all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==h for p,h in json.loads((OUT/'prior_frozen_bindings.json').read_text()).items()))
result={'status':'PASS','checks':checks,'total_checks':len(checks),'corrected_builder_sample_rows':sample_rows,'all_derived_rows_time_audited':rows,
 'year_bounds':[minyear,maxyear],'comparison':'all actual output times equal real calendar timestamps and independent existing available_after;not multiply-by-constant repair','elapsed_seconds':round(time.time()-start,2),'source_stocks_rows_read':0,
 'bounded_fresh_source_sample_rows':122880,'source_full_scan_count':1,'initial_error_evidence':str(OUT/'initial_timestamp_issue.json'),
 'code_sha256':{str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(__file__),OUT/'build_daily.py']}}
atomic(OUT/'time_regression_validation.json',result)
m['timestamp_regression']=result;m['status']='COMPLETE';m['data_complete']=True;m['time_acceptance_completed_at']=pd.Timestamp.now(tz='UTC').isoformat()
m['code_sha256'].update({str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [OUT/'build_daily.py',OUT/'daily_store.py',Path(__file__)]})
atomic(OUT/'store/manifest.json',m)
print(json.dumps({'status':'PASS','checks':len(checks),'time_rows':rows,'fresh_sample_rows':sample_rows,'elapsed_seconds':result['elapsed_seconds']}))
