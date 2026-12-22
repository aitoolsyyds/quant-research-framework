"""Real limited-case size diagnostics,independent Decimal and clock/age regressions."""
import hashlib,json,math,sys
from decimal import Decimal
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np,pandas as pd
from adapter import prepare_sources,calculate_size_diagnostics,available_after
OUT=Path(__file__).resolve().parent;ROOT=OUT.parents[3];B=OUT.parent
DATA=ROOT/'因子研究与量化选股/研究数据';DER=DATA/'Sharadar研究适用性审查_2026-12-01/derived'
CAL=DATA/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
checks={}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,d):(OUT/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(n,b):assert bool(b),n;checks[n]=True

def main():
 frozen={str(p):sha(p) for p in B.iterdir() if p.is_file()}
 for sub in ['frequency_v1','technical_v1','full_daily_v1','industry_size_readiness_v1']:
  frozen.update({str(p):sha(p) for p in (B/sub).iterdir() if p.is_file()})
 frozen[str(B/'full_daily_v1/store/manifest.json')]=sha(B/'full_daily_v1/store/manifest.json')
 put('prior_frozen_bindings.json',frozen)
 policy=json.loads((OUT/'policy.json').read_text());policyhash=sha(OUT/'policy.json')
 prices=pd.read_parquet(DER/'representative_daily_prices.parquet')
 shares=pd.read_parquet(DER/'representative_fundamental_versions.parquet')
 vendor=pd.read_parquet(B/'industry_size_readiness_v1/daily_value_examples.parquet')
 cal=pd.read_csv(CAL).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 cohort=prices[['permaticker','ticker']].drop_duplicates().sort_values('permaticker').reset_index(drop=True)
 vendor=vendor.loc[vendor.permaticker.isin(cohort.permaticker)].copy()
 vendor,shares,prices=prepare_sources(vendor,shares,prices,cal)
 scores=[cal.loc[cal.session_date.dt.to_period('M').eq(pd.Period(month)),'close_at'].max() for month in policy['score_months']]
 values=calculate_size_diagnostics(vendor,shares,prices,cal,cohort,scores,policy)
 values.to_parquet(OUT/'size_diagnostics.parquet',index=False)
 check('cohort_and_fixed_months',len(cohort)==21 and len(values)==63 and len(scores)==3)
 check('two_distinct_measures',{'vendor_reported_marketcap_snapshot_USD','ar_share_price_size_proxy_USD'}.issubset(values))
 check('unknown_industry_retained_null',values.historical_industry.isna().all())
 numeric=[]
 for i,row in values.iterrows():
  if pd.notna(row.vendor_reported_marketcap_snapshot_USD):
   expected=Decimal(str(row.vendor_marketcap_source_millions))*1000000
   check('vendor_decimal_'+str(i),Decimal(str(row.vendor_reported_marketcap_snapshot_USD))==expected)
   check('vendor_clock_'+str(i),row.vendor_available_at<=row.score_at and row.vendor_source_date.date()<row.score_at.date())
   check('vendor_age_'+str(i),row.vendor_age_sessions<=10)
   numeric.append({'kind':'vendor_reported_marketcap_snapshot_USD','ticker':row.ticker,'score_at':str(row.score_at),'source_date':str(row.vendor_source_date),'source_millions':str(row.vendor_marketcap_source_millions),'expected_USD':str(expected),'actual_USD':str(row.vendor_reported_marketcap_snapshot_USD)})
  if pd.notna(row.ar_share_price_size_proxy_USD):
   expected=Decimal(str(row.sharesbas_source))*Decimal(str(row.price_close_source))*Decimal(str(row.sharefactor_source))
   check('proxy_decimal_'+str(i),math.isclose(float(expected),row.ar_share_price_size_proxy_USD,rel_tol=1e-12,abs_tol=1e-6))
   check('proxy_clock_'+str(i),row.proxy_available_at==max(row.share_available_at,row.price_available_at) and row.proxy_available_at<=row.score_at)
   check('proxy_ages_'+str(i),row.share_age_days<=180 and row.share_report_age_days<=240 and row.price_age_sessions<=1)
   check('proxy_units_'+str(i),row.sharefactor_source==1 and row.share_currency_source=='USD' and row.share_dimension_source=='ARQ')
   numeric.append({'kind':'ar_share_price_size_proxy_USD','ticker':row.ticker,'score_at':str(row.score_at),'share_filing_date':str(row.share_filing_date),'price_date':str(row.price_source_date),'expected_USD':str(expected),'actual_USD':str(row.ar_share_price_size_proxy_USD)})
 check('no_zero_imputation',not (values.vendor_reported_marketcap_snapshot_USD.fillna(-1)==0).any() and not (values.ar_share_price_size_proxy_USD.fillna(-1)==0).any())
 check('missing_rows_keep_reason',values.loc[values.vendor_reported_marketcap_snapshot_USD.isna(),'vendor_missing_reason'].ne('').all() and values.loc[values.ar_share_price_size_proxy_USD.isna(),'proxy_missing_reason'].ne('').all())
 check('secondary_GOOG_not_copied',values.loc[values.ticker.eq('GOOG'),'ar_share_price_size_proxy_USD'].isna().all())
 check('MR_excluded',shares.loc[~shares.dimension.eq('ARQ'),'available_at'].isna().all())
 check('late_lastupdated_warning_retained',values.vendor_revision_warning.any() or values.share_revision_warning.any())
 # Actual GOOGL May17 record:check before,at,after first allowable clock.
 one=cohort.loc[cohort.ticker.eq('GOOGL')];real=vendor.loc[vendor.ticker.eq('GOOGL')&vendor.date.eq(pd.Timestamp('2007-05-17'))]
 point=real.available_at.iloc[0];clocktests=[]
 for delta in [-1,0,1]:
  clock=point+pd.Timedelta(seconds=delta);test=calculate_size_diagnostics(real,shares,prices,cal,one,[clock],policy).iloc[0]
  check('real_clock_'+str(delta),pd.notna(test.vendor_reported_marketcap_snapshot_USD)==(delta>=0))
  clocktests.append({'score_at':str(clock),'vendor_value':None if pd.isna(test.vendor_reported_marketcap_snapshot_USD) else float(test.vendor_reported_marketcap_snapshot_USD),'reason':test.vendor_missing_reason})
 # Session-age boundary10 accepted,11 rejected;uses actual calendar,not calendar-day approximation.
 sourcepos=cal.index[cal.session_date.eq(pd.Timestamp('2007-05-17'))][0]
 for age in [10,11]:
  clock=cal.iloc[sourcepos+age].close_at;test=calculate_size_diagnostics(real,shares,prices,cal,one,[clock],policy).iloc[0]
  check('stale_boundary_'+str(age),pd.notna(test.vendor_reported_marketcap_snapshot_USD)==(age==10))
 # Latest invalid value remains missing,not replaced with earlier good quote.
 invalid=real.copy();new=real.copy();new['date']=pd.Timestamp('2007-05-18');new['available_at']=pd.Timestamp('2007-05-21T20:00:00Z');new['marketcap']=np.nan
 bad=pd.concat([invalid,new],ignore_index=True);test=calculate_size_diagnostics(bad,shares,prices,cal,one,[pd.Timestamp('2007-05-22T20:00:00Z')],policy).iloc[0]
 check('latest_invalid_no_fallback',pd.isna(test.vendor_reported_marketcap_snapshot_USD) and test.vendor_missing_reason=='INVALID_VENDOR_MARKETCAP')
 # Unknown factor is local;no guessed exact fraction,zero or source measure substitution.
 subcohort=cohort.loc[cohort.ticker.eq('AAPL')];changed=shares.copy();changed.loc[changed.permaticker.eq(199059)&changed.dimension.eq('ARQ'),'sharefactor']=0.167
 test=calculate_size_diagnostics(vendor,changed,prices,cal,subcohort,[scores[0]],policy).iloc[0]
 check('unknown_factor_local_missing',pd.isna(test.ar_share_price_size_proxy_USD) and 'SHAREFACTOR_PRECISION_OR_UNIT_NOT_ACCEPTED' in test.proxy_missing_reason)
 # Explicit source-date perturbations verify the declared day limits;not real statements.
 boundary=[];clock=scores[1]
 template=shares.loc[shares.permaticker.eq(199059)&shares.dimension.eq('ARQ')&shares.available_at.le(clock)].sort_values('available_at').tail(1).copy()
 for filing_age,report_age,accepted in [(180,240,True),(181,240,False),(180,241,False)]:
  fake=template.copy();fake['date']=clock.tz_localize(None).normalize()-pd.Timedelta(days=filing_age)
  fake['reportperiod']=clock.tz_localize(None).normalize()-pd.Timedelta(days=report_age)
  fake['available_at']=available_after(fake.date,cal)
  test=calculate_size_diagnostics(vendor,fake,prices,cal,subcohort,[clock],policy).iloc[0]
  check('share_age_boundary_'+str(filing_age)+'_'+str(report_age),pd.notna(test.ar_share_price_size_proxy_USD)==accepted)
  boundary.append({'kind':'EXPLICIT_DATE_PERTURBATION_NOT_REAL_FILING','filing_age_days':filing_age,'report_age_days':report_age,'accepted':accepted,'reason':test.proxy_missing_reason})
 used=values.loc[values.ticker.eq('AAPL')&values.score_at.eq(clock),'price_source_date'].iloc[0]
 oldprices=prices.loc[~(prices.permaticker.eq(199059)&prices.date.eq(used))]
 test=calculate_size_diagnostics(vendor,shares,oldprices,cal,subcohort,[clock],policy).iloc[0]
 check('price_age2_rejected',pd.isna(test.ar_share_price_size_proxy_USD) and 'PRICE_STALE' in test.proxy_missing_reason and test.price_age_sessions==2)
 put('age_boundary_fixtures.json',boundary)
 # Adding only future input versions cannot change existing output at fixed clocks.
 early=min(scores);p_old=prices.loc[prices.available_at.le(early)];s_old=shares.loc[shares.available_at.le(early)];v_old=vendor.loc[vendor.available_at.le(early)]
 prefix=calculate_size_diagnostics(v_old,s_old,p_old,cal,cohort,[early],policy)
 full=calculate_size_diagnostics(vendor,shares,prices,cal,cohort,[early],policy)
 check('future_appends_do_not_change_prior_clock',prefix.equals(full))
 check('policy_unchanged_after_numeric_validation',sha(OUT/'policy.json')==policyhash)
 check('prior_B_products_untouched',all(sha(p)==h for p,h in frozen.items()))
 put('decimal_numeric_examples.json',numeric);put('real_clock_checks.json',clocktests)
 put('numeric_checks.json',{'status':'PASS','checks':checks,'total_checks':len(checks),'sample_rows':63,'vendor_numeric_rows':int(values.vendor_reported_marketcap_snapshot_USD.notna().sum()),'proxy_numeric_rows':int(values.ar_share_price_size_proxy_USD.notna().sum()),
  'vendor_missing_reasons':values.vendor_missing_reason.value_counts().to_dict(),'proxy_missing_reasons':values.proxy_missing_reason.value_counts().to_dict(),'no_population_coverage_claim':True})
 put('execution_receipt.json',{'command':f'.venv-qlib/bin/python -B "{__file__}"','policy_sha256':policyhash,'code_sha256':{str(p):sha(p) for p in [Path(__file__),OUT/'adapter.py']},
  'inputs':[str(DER/'representative_daily_prices.parquet'),str(DER/'representative_fundamental_versions.parquet'),str(B/'industry_size_readiness_v1/daily_value_examples.parquet'),str(CAL)],
  'source_rows':{'prices':len(prices),'financial_versions':len(shares),'vendor_daily_reused_rows':len(vendor)},'new_source_extraction':False,'large_source_scan':False,'effects_used_to_choose_policy':False,'external_transfer':False})
 print(json.dumps({'status':'PASS','checks':len(checks),'rows':63,'vendor_numeric':int(values.vendor_reported_marketcap_snapshot_USD.notna().sum()),'proxy_numeric':int(values.ar_share_price_size_proxy_USD.notna().sum())}))
if __name__=='__main__':main()
