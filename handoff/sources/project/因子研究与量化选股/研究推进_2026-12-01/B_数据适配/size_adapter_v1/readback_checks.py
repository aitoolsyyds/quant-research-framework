"""Independent saved-output join,calendar,age,and Decimal verification."""
import hashlib,json,sys,math
from decimal import Decimal
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd,numpy as np
OUT=Path(__file__).resolve().parent;ROOT=OUT.parents[3]
r=json.loads((OUT/'execution_receipt.json').read_text());v=pd.read_parquet(OUT/'size_diagnostics.parquet');policy=json.loads((OUT/'policy.json').read_text())
checks={}
def check(n,b):assert bool(b),n;checks[n]=True
check('code_and_policy_bound',all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==h for p,h in r['code_sha256'].items()) and hashlib.sha256((OUT/'policy.json').read_bytes()).hexdigest()==r['policy_sha256'])
check('unique_diagnostic_key',not v.duplicated(['permaticker','score_at']).any())
check('separate_measures_and_no_future_labels',not any(c in v for c in ['score','direction','label','forward_return','future_return']) and v.historical_industry.isna().all())
cal=pd.read_csv(r['inputs'][-1]);cal.session_date=pd.to_datetime(cal.session_date);cal['close']=pd.to_datetime(cal['close'],utc=True)
for prefix,datecol in [('vendor','vendor_source_date'),('share','share_filing_date'),('price','price_source_date')]:
 for row in v.loc[v[datecol].notna()].itertuples():
  date=pd.Timestamp(getattr(row,datecol));expected=cal.loc[cal.session_date.gt(date),'close'].iloc[0]
  assert expected==getattr(row,prefix+'_available_at') and expected<=row.score_at
 check(prefix+'_all_source_times_exact_actual_calendar',True)
 if prefix!='share':
  for row in v.loc[v[datecol].notna()].itertuples():
   expected=int(((cal.session_date.gt(pd.Timestamp(getattr(row,datecol)))) & cal['close'].le(row.score_at)).sum())
   assert expected==getattr(row,prefix+'_age_sessions')
  check(prefix+'_ages_match_independent_session_count',True)
rawshares=pd.read_parquet(r['inputs'][1]);rawshares['date']=pd.to_datetime(rawshares.date);rawshares['reportperiod']=pd.to_datetime(rawshares.reportperiod)
for row in v.loc[v.share_filing_date.notna()].itertuples():
 source=rawshares.loc[rawshares.permaticker.eq(row.permaticker)&rawshares.dimension.eq('ARQ')&rawshares.date.eq(row.share_filing_date)&rawshares.reportperiod.eq(row.share_reportperiod)]
 assert len(source)==1 and source.sharesbas.iloc[0]==row.sharesbas_source and source.sharefactor.iloc[0]==row.sharefactor_source
 assert row.share_age_days==(row.score_at.date()-row.share_filing_date.date()).days
check('shares_match_exact_ARQ_primary_key',True)
rawprices=pd.read_parquet(r['inputs'][0]);rawprices.date=pd.to_datetime(rawprices.date)
for row in v.loc[v.price_source_date.notna()].itertuples():
 source=rawprices.loc[rawprices.permaticker.eq(row.permaticker)&rawprices.date.eq(row.price_source_date)]
 assert len(source)==1 and source.close.iloc[0]==row.price_close_source
check('prices_match_exact_native_date',True)
for row in v.loc[v.ar_share_price_size_proxy_USD.notna()].itertuples():
 expected=Decimal(str(row.sharesbas_source))*Decimal(str(row.price_close_source))*Decimal(str(row.sharefactor_source))
 assert math.isclose(float(expected),row.ar_share_price_size_proxy_USD,rel_tol=1e-12,abs_tol=1e-6)
 assert row.proxy_available_at==max(row.price_available_at,row.share_available_at)<=row.score_at
check('proxy_decimal_and_dependency_max',True)
check('missing_reasons_no_zero_fill',v.loc[v.vendor_reported_marketcap_snapshot_USD.isna(),'vendor_missing_reason'].ne('').all() and v.loc[v.ar_share_price_size_proxy_USD.isna(),'proxy_missing_reason'].ne('').all())
check('prior_B_products_frozen',all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==h for p,h in json.loads((OUT/'prior_frozen_bindings.json').read_text()).items()))
result={'status':'PASS','checks':checks,'total_checks':len(checks),'scope':'saved outputs rejoined to raw case sources and actual calendar;no factor efficacy'}
(OUT/'independent_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS','checks':len(checks)}))
