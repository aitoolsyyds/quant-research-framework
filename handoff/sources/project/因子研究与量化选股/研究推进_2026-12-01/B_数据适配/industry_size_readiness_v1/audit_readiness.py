"""Bounded source samples and historical industry/size readiness;no factor effects."""
import hashlib,json,sys
from decimal import Decimal
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np,pandas as pd,pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent;ROOT=OUT.parents[3]
DATA=ROOT/'因子研究与量化选股/研究数据';REVIEW=DATA/'Sharadar研究适用性审查_2026-12-01';DER=REVIEW/'derived';CLEAN=DATA/'Sharadar全历史_2026-12-01/clean'
sys.path.insert(0,str(OUT.parent/'full_daily_v1'));from daily_store import read_security
sys.path.insert(0,str(ROOT/'因子研究与量化选股/研究框架'));from sharadar_adapter import available_after
CAL=DATA/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
ENTRY=REVIEW/'review_batch_v2_1/batch_interface_v2_1.json'
FIELDS=DATA/'Sharadar全量资源交付复核_2026-12-01/字段与类型.csv'
checks={}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def put(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(n,b):assert bool(b),n;checks[n]=True

def sic_code(x):
 if x=='':return None
 n=Decimal(str(x));return str(int(n)) if n.is_finite() and n==n.to_integral_value() else None

def main():
 # Freeze code/contracts/manifests only,no new hash of large source/data files.
 frozen={str(p):sha(p) for p in OUT.parent.iterdir() if p.is_file()}
 for name in ['frequency_v1','technical_v1','full_daily_v1']:
  frozen.update({str(p):sha(p) for p in (OUT.parent/name).iterdir() if p.is_file()})
 frozen[str(OUT.parent/'full_daily_v1/store/manifest.json')]=sha(OUT.parent/'full_daily_v1/store/manifest.json')
 put('prior_frozen_bindings.json',frozen)
 master=pd.read_csv(DER/'security_master_native.csv',keep_default_na=False)
 field_registry=pd.read_csv(FIELDS,keep_default_na=False)
 descriptions=read(DER/'official_field_descriptions.json')
 wanted={'tickers':{'siccode','sicsector','sicindustry','famaindustry','sector','industry','scalemarketcap','currency','relatedtickers','lastupdated'},
   'daily':{'date','lastupdated','marketcap','ev','pb','pe','ps'},'fundamentals':{'date','dimension','lastupdated','marketcap','sharesbas','sharefactor','price','fxusd'}}
 put('official_field_excerpt.json',[x for x in descriptions if x['table'] in wanted and x['indicator'] in wanted[x['table']]])
 field_registry.loc[[row.table in wanted and row.field in wanted[row.table] for row in field_registry.itertuples()]].to_csv(OUT/'available_fields.csv',index=False)
 footers={}
 for name in ['daily','fundamentals','tickers']:
  p=CLEAN/f'{name}.parquet';f=pq.ParquetFile(p);footers[name]={'path':str(p),'bytes':p.stat().st_size,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'schema':str(f.schema_arrow),'new_full_hash':False}
 put('input_inventory.json',{'registry_rows':len(field_registry),'registry_unique_table_fields':len(field_registry.drop_duplicates(['table','field'])),'footers':footers,
  'reused_QA':{'daily':read(CLEAN/'daily.audit.json'),'fundamentals':read(DER/'full_fundamental_quality_summary.json')},
  'source_note':'daily structural QA is not marketcap point-in-time/numerical coverage validation;fundamental summary mainly assets checks'})
 cal=pd.read_csv(CAL).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 daily=next(pq.ParquetFile(CLEAN/'daily.parquet').iter_batches(batch_size=8192)).to_pandas()
 cols=['ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','sharesbas','price','sharefactor','marketcap','fxusd']
 facts=next(pq.ParquetFile(CLEAN/'fundamentals.parquet').iter_batches(batch_size=4096,columns=cols)).to_pandas()
 dmap=daily.merge(master[['ticker','permaticker','category']],on='ticker',how='left',validate='many_to_one')
 dmap['marketcap_usd']=pd.to_numeric(dmap.marketcap,errors='coerce')*1e6
 dmap['policy_available_at']=available_after(pd.to_datetime(dmap.date),cal)
 selected=dmap.loc[dmap.ticker.isin(['AAPL','GOOGL','BRK.B'])].copy()
 selected['source_scope']='FIRST8192_ROWS_ONLY';selected['me_scope']='VENDOR_ME_ON_NATIVE_KEY_NOT_PROVEN_CLASS_ME';selected['strict_pit_ready']=False
 selected.to_parquet(OUT/'daily_value_examples.parquet',index=False)
 check('million_conversion_examples',all(Decimal(str(a))*1000000==Decimal(str(b)) for a,b in zip(selected.marketcap,selected.marketcap_usd)))
 # Formula checks preserve all input precision;large errors are not silently called exact matches.
 formula=[]
 for ticker in ['BLK','CCMP','AACG','VNET','BP','NEN']:
  row=facts.loc[facts.ticker.eq(ticker)&facts.dimension.str.startswith('AR')].iloc[0]
  a,b,factor,reported=[Decimal(str(row[x])) for x in ['sharesbas','price','sharefactor','marketcap']]
  product=a*b*factor;implied=reported/(a*b)
  avail=available_after(pd.Series([pd.Timestamp(row.date)]),cal).iloc[0]
  precision='MATCH_WITHIN_1_USD' if abs(reported-product)<=1 else 'ROUNDED_SHAREFACTOR_OR_OTHER_SOURCE_PRECISION_LIMIT'
  record={**row.to_dict(),'permaticker':int(master.loc[master.ticker.eq(ticker),'permaticker'].iloc[0]),'formula_product_USD':str(product),'source_marketcap_USD':str(reported),
   'difference_USD':str(reported-product),'implied_factor_from_source_value':str(implied),'ar_policy_available_at':str(avail),'status':precision,
   'no_inferred_factor_replacement':True,'strict_pit_ready':False}
  formula.append(record)
 check('non1_factor_not_doubled',next(x for x in formula if x['ticker']=='AACG')['status']=='MATCH_WITHIN_1_USD')
 check('rounded_factor_issue_retained',next(x for x in formula if x['ticker']=='VNET')['status']!='MATCH_WITHIN_1_USD')
 put('fundamental_formula_examples.json',formula)
 # Align limited source row dates against accepted history,without rebuilding prices.
 price_checks=[]
 for row in formula:
  quotes=read_security(OUT.parent/'full_daily_v1/store',row['permaticker'],start=row['date'],end=row['date'],columns=['close','closeunadj'])
  same=len(quotes)==1 and abs(Decimal(str(quotes.close.iloc[0]))-Decimal(row['price']))<=Decimal('0.000001')
  price_checks.append({'ticker':row['ticker'],'date':row['date'],'fundamental_price':row['price'],'quote_close':None if quotes.empty else str(quotes.close.iloc[0]),
   'status':'SAME_SPLIT_ADJUSTED_PRICE' if same else 'LOCAL_PRICE_BASIS_OR_ID_DATE_REVIEW','no_adoption_without_units_and_availability':True})
 put('price_basis_checks.json',price_checks)
 # Native class coverage is observed from small metadata;related tickers are not a dated issuer key.
 multiclass=pq.read_table(CLEAN/'tickers.parquet',filters=[('ticker','in',['GOOG','GOOGL','BRK.A','BRK.B'])],columns=['table','ticker','permaticker','category','currency','relatedtickers']).to_pandas()
 multiclass.to_csv(OUT/'multiclass_metadata_examples.csv',index=False)
 check('GOOG_secondary_not_fundamental_key',not ((multiclass.table=='fundamentals')&(multiclass.ticker=='GOOG')).any())
 check('GOOGL_primary_has_fundamental_key',((multiclass.table=='fundamentals')&(multiclass.ticker=='GOOGL')).any())
 bridges=pd.read_csv(DER/'issuer_factor_bridges.csv',keep_default_na=False)
 bridges.loc[bridges.source_ticker.isin(['GOOG','GOOGL','BRK.A','BRK.B'])].to_csv(OUT/'dated_bridge_examples.csv',index=False)
 # Small SIC tables only;no static backcast is adopted as historical sector/industry.
 intervals=pd.read_csv(DER/'sic_intervals_vendor_reconstruction.csv',keep_default_na=False)
 events=pd.read_csv(DER/'paired_historical_events.csv',keep_default_na=False);sic_events=events.loc[events.event_family.eq('sicchange')&events.pair_valid.eq(True)]
 issues=read(DER/'sic_chain_issues.json');conflict={x['ticker'] for x in issues};with_events=set(sic_events.ticker)
 sic_stats={'interval_rows':len(intervals),'securities':int(intervals.permaticker.nunique()),'paired_sic_event_rows':len(sic_events),'securities_with_paired_sic_events':len(with_events),
  'securities_without_paired_sic_events':master.ticker.map(lambda x:x not in with_events).sum().item(),'missing_code_interval_rows':int(intervals.sic_code.eq('').sum()),'chain_issue_rows':len(issues),'chain_issue_securities':len(conflict),
  'no_event_backcast_adopted':False,'strict_known_at_vintage_verified':False}
 put('industry_inventory.json',sic_stats)
 industry=[]
 for ticker,date in [('A','2015-05-11'),('A','2015-05-12'),('AAPL','2010-01-29'),('GOOG','2014-04-30'),('AAIC','2019-03-05')]:
  hit=intervals.loc[intervals.ticker.eq(ticker)&intervals.start_date.le(date)&(intervals.end_date_exclusive.eq('')|intervals.end_date_exclusive.gt(date))]
  assert len(hit)==1
  code=sic_code(hit.iloc[0].sic_code)
  status='LOCAL_SIC_CHAIN_CONFLICT' if ticker in conflict else ('PAIRED_EVENT_RECONSTRUCTION_ONLY' if ticker in with_events else 'STATIC_BACKCAST_NOT_ADOPTED')
  industry.append({'ticker':ticker,'permaticker':int(hit.iloc[0].permaticker),'score_or_boundary_date':date,'source_interval_start':hit.iloc[0].start_date,
   'source_interval_end_exclusive':hit.iloc[0].end_date_exclusive,'source_reconstructed_code':code,'adopted_historical_code':None,
   'status':status,'actual_known_at':None,'strict_then_known_ready':False,'boundary_case_not_necessarily_Nasdaq_eligible':ticker in ['A','AAIC']})
 check('sic_effective_boundary',industry[0]['source_reconstructed_code']=='3825' and industry[1]['source_reconstructed_code']=='3826')
 check('no_current_sic_adoption',all(x['adopted_historical_code'] is None for x in industry if x['status']=='STATIC_BACKCAST_NOT_ADOPTED'))
 check('sic_conflict_local',industry[-1]['status']=='LOCAL_SIC_CHAIN_CONFLICT')
 put('industry_date_examples.json',industry)
 # Four actual month-end source rows,joined to v2 eligibility only by native ID and month.
 keys=[('ASMB','2025-06-30'),('SLS','2012-12-31'),('RIME','2011-05-31'),('MLKN','2013-12-31')]
 cases=dmap.loc[[any(x.ticker==a and x.date==b for a,b in keys) for x in dmap.itertuples()]].copy()
 entry=read(ENTRY);ep=entry['datasets']['eligibility'];filters=[]
 for x in cases.itertuples():filters.append([('score_month','=',int(x.date[:7].replace('-',''))),('permaticker','=',int(x.permaticker))])
 ec=['score_month','permaticker','security_id','eligible','eligibility_reason','eligibility_asof_utc','sic_reconstructed','exchange_reconstructed','venue_has_paired_history_events']
 elig=pq.read_table(ep,columns=ec,filters=filters).to_pandas();scorecases=[]
 for x in cases.itertuples():
  month=int(x.date[:7].replace('-',''));e=elig.loc[elig.permaticker.eq(int(x.permaticker))&elig.score_month.eq(month)].iloc[0]
  score=pd.Timestamp(e.eligibility_asof_utc);available=x.policy_available_at
  scorecases.append({'ticker':x.ticker,'permaticker':int(x.permaticker),'daily_date':x.date,'source_marketcap_millions':x.marketcap,'vendor_marketcap_USD':str(Decimal(x.marketcap)*1000000),
    'lastupdated_is_not_disclosure_at':x.lastupdated,'historical_eligible':bool(e.eligible),'eligibility_reason':e.eligibility_reason,'score_at':str(score),
    'policy_available_at':str(available),'same_month_end_row_usable_at_score':bool(available<=score),'strict_PIT_vintage_ready':False,
    'inherited_eligibility_sic_not_adopted_as_industry':str(e.sic_reconstructed),'industry_status':'REQUIRES_SEPARATE_HISTORICAL_INDUSTRY_CONTRACT'})
 check('four_real_scoring_dates',len(scorecases)==4)
 check('same_close_values_not_yet_available',not any(x['same_month_end_row_usable_at_score'] for x in scorecases))
 put('historical_score_date_examples.json',scorecases)
 check('prior_deliveries_frozen',all(sha(p)==h for p,h in frozen.items()))
 put('validation.json',{'status':'PASS_BOUNDED_READINESS_INVENTORY','checks':checks,'total_checks':len(checks),'sample_counts':{'daily_source_rows_read':8192,'fundamental_source_rows_read':4096,'formula_examples':6,'scoring_examples':4},
  'no_full_daily_or_fundamental_scan':True,'sample_coverage_not_full_population':True,'not_numerical_or_PIT_acceptance_for_all_marketcap':True})
 put('execution_receipt.json',{'command':f'.venv-qlib/bin/python -B "{__file__}"','code_sha256':sha(__file__),'sources':[str(p) for p in [FIELDS,ENTRY,DER/'official_field_descriptions.json',DER/'sic_intervals_vendor_reconstruction.csv',DER/'paired_historical_events.csv',DER/'sic_chain_issues.json']],
  'read_scope':'one8192-row daily batch,one4096-row fundamentals batch,small metadata/SIC/bridge files;four native/month filtered eligibility cases;6 single-date accepted-price reads','full_daily_store_modified':False,'effects_read_or_computed':False,'external_raw_transfer':False})
 print(json.dumps({'status':'PASS','checks':len(checks),'industry':sic_stats,'price_checks':price_checks},ensure_ascii=False))
if __name__=='__main__':main()
