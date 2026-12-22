"""B5 data-only audit,new output location;no frozen scripts executed as jobs."""
import hashlib,json,sys,datetime
from pathlib import Path
from decimal import Decimal
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
from interfaces import ROOT,BOARD,B,ENTRY,load,calendar,prices_asof,bars_asof,qualification_at,vendor_size_snapshot
OUT=Path(__file__).resolve().parent;DATA=BOARD/'研究数据';REVIEW=DATA/'Sharadar研究适用性审查_2026-12-01';DER=REVIEW/'derived';C=BOARD/'研究推进_2026-12-01/C_程序规则/delayed_universe_v1'
checks={}
def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(name,value):(OUT/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(name,value):assert bool(value),name;checks[name]='PASS'
def event(name,result,evidence):
 with (OUT/'operations.jsonl').open('a') as f:f.write(json.dumps({'recorded_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'actor':'B5','event':name,'result':result,'evidence':evidence,'stage':5},ensure_ascii=False)+'\n')

def main():
 entry=read(ENTRY);store=B/'full_daily_v1/store';sm=read(store/'manifest.json');vendor=B/'full_vendor_size_v1';vm=read(vendor/'run_manifest.json')
 # Bind small definitions/code/receipts and only stat/footer large data,no GB hashes.
 paths=[Path('/Users/LOCAL_USER/.codex/AGENTS.md'),ROOT/'AGENTS.md',BOARD/'AGENTS.md',ROOT/'总体规划与验收标准.md',ENTRY,
   Path(entry['datasets']['security_master']),Path(entry['calendar']['path']),store/'manifest.json',store/'security_index.csv',
   B/'full_daily_v1/time_regression_validation.json',B/'full_daily_v1/reader_contract.json',B/'full_daily_v1/daily_store.py',
   DER/'full_price_quality_summary.json',B/'frequency_v1/frequency.py',B/'frequency_v1/validation.json',
   vendor/'run_manifest.json',vendor/'policy.json',vendor/'reader.py',vendor/'panel_core.py',vendor/'validation.json',
   B/'industry_size_readiness_v1/readiness_matrix.json',B/'industry_size_readiness_v1/join_time_contract.json',
   C/'input_interface.json',C/'universe.py',C/'legacy_v2_rule.py',C/'rules.json',C/'clock_schedule.json',C/'period_guard_patch.json',
   DER/'sic_intervals_vendor_reconstruction.csv',DER/'sic_chain_issues.json',DER/'paired_historical_events.csv',DER/'official_field_descriptions.json']
 for folder in ['size_adapter_v1','size_adapter_v1_1']:
  paths.extend([B/folder/'adapter.py',B/folder/('policy.json' if folder.endswith('_v1') else 'boundary_contract.json')])
 frozen={str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns} for p in paths}
 put('input_bindings.json',{'files':frozen,'large_content_hashes_not_rerun':True,'scope':'small actual code/definition/evidence;large files stat/footer below'})
 check('canonical_entry_v2_1_only',entry['version']=='sharadar-purpose-batch-v2.1-metadata-correction' and '/review_batch_v2/' in entry['datasets']['eligibility'])
 check('old_quote_store_complete',sm['status']=='COMPLETE' and sm['data_complete'] and sm['scope']=='ALL_SOURCE_ROWS')
 check('old_quote_code_bound',all(sha(p)==h for p,h in sm['code_sha256'].items()))
 check('old_quote_source_same_stat',Path(sm['source']['path']).stat().st_size==sm['source']['bytes'] and Path(sm['source']['path']).stat().st_mtime_ns==sm['source']['mtime_ns'])
 partitions=[]
 for part in sm['partitions']:
  file=Path(part['path']);f=pq.ParquetFile(file);assert f.metadata.num_rows==part['rows'] and file.stat().st_size==part['bytes']
  partitions.append({'path':str(file),'rows':f.metadata.num_rows,'bytes':file.stat().st_size,'row_groups':f.num_row_groups})
 check('all64_quote_bucket_footers',len(partitions)==64 and sum(p['rows'] for p in partitions)==45634071)
 cal=calendar();days=cal.session_date.to_numpy(dtype='datetime64[D]');index=pd.read_csv(store/'security_index.csv',keep_default_na=False)
 priced=index.loc[index.source_rows>0].copy();lo=np.searchsorted(days,pd.to_datetime(priced.source_min_date).to_numpy(dtype='datetime64[D]'),side='left');hi=np.searchsorted(days,pd.to_datetime(priced.source_max_date).to_numpy(dtype='datetime64[D]'),side='right')
 priced['expected_sessions_within_source_span']=hi-lo;priced['gap_count_within_source_span']=hi-lo-priced.source_rows.to_numpy()
 priced.to_csv(OUT/'quote_span_coverage.csv',index=False)
 check('global_span_gap_count_zero',priced.gap_count_within_source_span.eq(0).all())
 counts=sm['counts'];qa=read(DER/'full_price_quality_summary.json')
 check('full_quote_QA_values_match',all(counts[k]==v for k,v in qa['counts'].items() if k in counts) and qa['duplicate_key_groups']==0 and counts['non_session']==0 and counts['missing_availability']==0)
 put('quote_qc.json',{'status':'PASS_OBSERVED_SOURCE_SPAN_AND_FIXED_UNITS','raw_rows':45635360,'mapped_rows':45634071,'quarantine_rows':1289,'source_securities':21052,'priced_securities':21050,
   'before_after':'no further price values changed byB5;all original mapped rows retained','reused_full_QA':qa,'reused_all_row_time_audit':read(B/'full_daily_v1/time_regression_validation.json')['status'],
   'span_expected_sessions':int(priced.expected_sessions_within_source_span.sum()),'span_gap_count':int(priced.gap_count_within_source_span.sum()),'gap_proof_dependencies':'counts+first/last date+inherited uniqueness/non-session QA;not independent value rescan',
   'limits':['source span is not complete precoverage/listing history','zero volume retained observation,not executable trade','no economic return/right certification','full-source values not newly rescanned'],
   'field_bits':{'0':'open','1':'high','2':'low','3':'close','4':'volume','5':'closeadj','6':'closeunadj','7':'OHLC order','8':'non-session','9':'availability'},'current_global_bad_field_rows':{k:v for k,v in counts.items() if k.startswith('bad_')},
   'zero_volume_rows':counts['zero_volume'],'quarantine_objects':sm['quarantine'],'units':sm['units'],'bucket_footer_binding':partitions})
 event('quote source QC and gap coverage checked','PASS','quote_qc.json;quote_span_coverage.csv')
 # Full canonical qualification disposition,using source rules rather than current-exchange shortcuts.
 keycols=['score_month','permaticker','security_id','eligibility_asof_utc','venue_has_paired_history_events','venue_evidence_basis','category_snapshot','sic_reconstructed','has_exact_month_end_price','last_trade_session_inclusive','label_availability_filters_membership','unconditional_current_exchange_backfill']
 eligible=pq.read_table(entry['datasets']['eligibility'],filters=[('eligible','=',True)],columns=keycols).to_pandas()
 full_reason=pq.read_table(entry['datasets']['eligibility'],columns=['eligibility_reason'])['eligibility_reason'];source_reasons={x['values']:int(x['counts']) for x in pc.value_counts(full_reason).to_pylist()}
 check('canonical489882_keys',len(eligible)==489882 and not eligible.duplicated(['permaticker','score_month']).any())
 back=eligible.venue_evidence_basis.eq('LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION');paired=eligible.venue_has_paired_history_events
 check('backcast330288_and_paired159594',int(back.sum())==330288 and int(paired.sum())==159594 and (back==~paired).all())
 check('qualification_not_label_or_unconditional_current_venue',not eligible.label_availability_filters_membership.any() and not eligible.unconditional_current_exchange_backfill.any() and eligible.last_trade_session_inclusive.all())
 check('ADR_not_silently_ordinary',not eligible.category_snapshot.str.startswith('ADR').any())
 eligible.assign(backcast_assumption=back,paired_subset=paired).groupby('score_month').agg(qualified=('permaticker','size'),backcast=('backcast_assumption','sum'),paired=('paired_subset','sum')).to_csv(OUT/'qualification_by_month.csv')
 # All canonical clocks+availability warmup,from complete source-span index,no factors.
 eligible['canonical_clock']=pd.to_datetime(eligible.eligibility_asof_utc,utc=True)+pd.Timedelta(seconds=1)
 sessions=cal.assign(month=cal.session_date.dt.year*100+cal.session_date.dt.month,position=np.arange(len(cal)))
 monthpos=sessions.groupby('month').position.max();bound=priced.set_index('permaticker')
 mapped_history=eligible.permaticker.isin(priced.permaticker).to_numpy()
 minpos=eligible.permaticker.map(pd.Series(lo,index=priced.permaticker)).fillna(len(cal)).to_numpy();maxpos=eligible.permaticker.map(pd.Series(hi-1,index=priced.permaticker)).fillna(-1).to_numpy();endpos=eligible.score_month.map(monthpos).to_numpy()
 history=np.maximum(0,np.minimum(maxpos,endpos-1)-minpos+1).astype('int64')
 coverage=eligible[['score_month','permaticker','security_id','canonical_clock']].copy();coverage['available_daily_sessions_before_clock']=history
 for n in [1,15,21,63,126,252]:coverage[f'has_{n}_sessions']=history>=n
 freq_coverage={}
 for frequency,code in [('weekly','W-FRI'),('monthly','M')]:
  c=cal.copy();c['period']=c.session_date.dt.to_period(code).astype(str);periods=c.groupby('period',sort=True).session_date.agg(['min','max'])
  pmax=np.searchsorted(days,periods['max'].to_numpy(dtype='datetime64[D]'));pmin=np.searchsorted(days,periods['min'].to_numpy(dtype='datetime64[D]'))
  valid=cal.close_at.shift(-1).iloc[pmax].notna().to_numpy();pmax=pmax[valid];pmin=pmin[valid]
  avail=cal.close_at.shift(-1).iloc[pmax].dt.as_unit('ns').astype('int64').to_numpy();clock=eligible.canonical_clock.dt.as_unit('ns').astype('int64').to_numpy()
  last=np.searchsorted(avail,clock,side='right')-1;ok=(last>=0)&(minpos<=pmin[np.maximum(last,0)])&(maxpos>=pmax[np.maximum(last,0)])
  coverage['latest_available_'+frequency+'_calendar_period_complete']=ok;freq_coverage[frequency]={'complete_source_coverage':int(ok.sum()),'partial_or_before_source_coverage':int((~ok).sum()),'basis':'index/calendar sufficiency only;not all-market numerical bar synthesis'}
 coverage.to_parquet(OUT/'warmup_coverage.parquet',index=False)
 put('coverage_qc.json',{'status':'PASS_COUNTS_WITH_LOCAL_WARMUP_EXCLUSIONS','canonical_keys':len(coverage),'qualified_keys_without_mapped_history':int((~mapped_history).sum()),'unmapped_ids':eligible.loc[~mapped_history,'permaticker'].unique().tolist(),'daily_history_thresholds':{str(n):{'sufficient':int((history>=n).sum()),'insufficient':int((history<n).sum())} for n in [1,15,21,63,126,252]},
  'thresholds':'generic data lookback lengths,not new indicator specification or computed raw values','weekly_monthly':freq_coverage,'history_lag':'source last session allowed at canonical clock is previous session underfirst-next-close policy','existing_21case_bar_counts':read(B/'frequency_v1/validation.json')['outputs']})
 put('qualification_qc.json',{'status':'PASS_CONDITIONAL_VENDOR_RECONSTRUCTION','source_rows':sum(source_reasons.values()),'qualified':len(eligible),'source_reasons':source_reasons,'category_counts':eligible.category_snapshot.value_counts().to_dict(),
   'backcast_assumption_rows':330288,'paired_subset_rows':159594,'paired_not_full_population':True,'all_qualified_have_source_month_end_observation':bool(eligible.has_exact_month_end_price.all()),
   'scope':'historically Nasdaq-listed ordinary common underapproved source reconstruction,not current survivors/Nasdaq100','limitations':['no-event last-listed backcast remains explicit completeness assumption','paired history does not prove actual announcement known-at or full historical type coverage','historical SIC6798 proxy not comprehensive REIT legal classification','unknown ADR/certificate/unit-before-separation states locally excluded,not guessed']})
 event('canonical qualification and generic warmup coverage checked','PASS_CONDITIONAL','qualification_qc.json;coverage_qc.json')
 # Four complete real histories:independent field/availability checks without source-GB scan.
 rawcase=pd.read_parquet(DER/'representative_daily_prices.parquet');rawcase.date=pd.to_datetime(rawcase.date)
 storemod=load('B5_quote_readback',B/'full_daily_v1/daily_store.py');reals=[]
 for pid in [199059,198508,195146,199995]:
  d=storemod.read_security(store,pid);src=rawcase.loc[rawcase.permaticker.eq(pid)].sort_values('date').reset_index(drop=True)
  check('real_quote_count_'+str(pid),len(d)==len(src))
  for field in ['open','high','low','close','volume','closeadj','closeunadj']:check('real_quote_'+str(pid)+'_'+field,np.array_equal(d[field],src[field]))
  expected=pd.to_datetime(d.date).map(cal.set_index('session_date').close_at.shift(-1));check('real_actual_availability_'+str(pid),all(a==b for a,b in zip(d.available_at,expected)))
  check('real_time_year_and_after_'+str(pid),(d.available_at>d.bar_close_at).all() and d.available_at.dt.year.min()>=1997)
  reals.append({'permaticker':pid,'rows':len(d),'source_min':str(min(d.date)),'source_max':str(max(d.date)),'zero_volume':int(d.zero_volume.sum()),'status':'PASS'})
 put('real_quote_readback.json',reals)
 # Actual aggregate arithmetic only,not indicator calculations.
 agg=load('B5_aggregate_kernel',B/'frequency_v1/frequency.py');aggregation=[]
 for ticker,frequency,start,end in [('AAPL','monthly','2020-08-01','2020-08-31'),('MSFT','weekly','2023-11-20','2023-11-24')]:
  frame=rawcase.loc[rawcase.ticker.eq(ticker)&rawcase.date.between(start,end)].sort_values('date').copy();frame.attrs.update(input_kind='daily',daily_source_complete=True,source_path=str(DER/'representative_daily_prices.parquet'))
  actual=agg.aggregate_bars(frame,cal,frequency,snapshot_id=sm['snapshot_id'],data_through_session=end,signal_at='2026-12-01T21:00:00Z')
  check('real_bar_one_'+ticker,len(actual)==1 and actual.complete.all());row=actual.iloc[0]
  hand={'open':frame.open.iloc[0],'high':frame.high.max(),'low':frame.low.min(),'close':frame.close.iloc[-1],'volume':sum(Decimal(str(v)) for v in frame.volume)}
  check('real_bar_values_'+ticker,all(np.isclose(float(v),row[k],rtol=1e-12,atol=1e-8) for k,v in hand.items()))
  aggregation.append({'ticker':ticker,'frequency':frequency,'range':[start,end],'hand':{k:str(v) for k,v in hand.items()},'sessions':len(frame),'period_close_at':str(row.period_close_at),'available_at':str(row.available_at),'status':'PASS'})
 put('bar_arithmetic_checks.json',aggregation)
 # C's date-state interface:canonical sample reproduction,actual delayed clock,and fixed invalid-period guard.
 u=load('B5_universe_engine',C/'universe.py').HistoricalUniverse();delaykeys=pd.read_parquet(C/'eligible_keys.parquet');delaykeys['score_month']=delaykeys.period_id.astype('int64')
 cross=eligible[['score_month','security_id']].merge(delaykeys[['score_month','security_id']],on=['score_month','security_id'],how='outer',indicator=True)
 changes=cross._merge.value_counts();check('all_delayed_key_delta',len(delaykeys)==489677 and int(changes.get('right_only',0))==201 and int(changes.get('left_only',0))==406 and int(changes.get('both',0))==489476)
 schedules=read(C/'clock_schedule.json');clock_records=[]
 for period in ['201001','201706','202512']:
  meta=next(x for x in schedules if x['period_id']==period);clock=pd.Timestamp(meta['signal_available_at']);day=cal.loc[cal.session_date.eq(pd.Timestamp(meta['decision_date'])),'close_at'].iloc[0]
  check('actual_delayed_clock_'+period,clock==day+pd.Timedelta(seconds=1))
  if period=='201001':
   q=u.query_at(clock,period_id=period);oldset=set(delaykeys.loc[delaykeys.period_id.eq(period),'security_id']);check('fresh_full_master_delayed_query',len(q)==21052 and set(q.loc[q.eligible,'security_id'])==oldset)
  clock_records.append({'period_id':period,'canonical_membership_date':meta['canonical_membership_date'],'actual_decision':str(clock),'source_delay_classification':'conditional effective-date state,not original-known-at'})
 try:u.query_at('2020-01-31T21:00:01Z',period_id='202013',security_ids=['SHARADAR:199059'])
 except ValueError:check('C_period_guard_202013_fixed',True)
 else:raise AssertionError('C invalid period guard still broken')
 legal=u.query_at('2010-02-01T21:00:01Z',period_id='201001',security_ids=['SHARADAR:199059']);check('C_legitimate_cross_month',len(legal)==1 and legal.period_id.iloc[0]=='201001')
 boundaries=[]
 life=pd.read_csv(DER/'listing_life_boundaries.csv',keep_default_na=False)
 for row in life.loc[life.common_unit_separation_dates.ne('')].head(30).itertuples():
  day=row.common_unit_separation_dates.split(';')[0]
  before=(pd.Timestamp(day)-pd.Timedelta(days=1)).strftime('%Y-%m-%d');sid='SHARADAR:'+str(row.permaticker)
  a=u.query_at(before,security_ids=[sid]).iloc[0];b=u.query_at(day,security_ids=[sid]).iloc[0]
  if a.eligibility_reason=='UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION':
   boundaries.append({'type':'unit_separation','security_id':sid,'date':day,'before':a.eligibility_reason,'on':b.eligibility_reason});check('real_unit_preseparation_not_backfilled',not a.eligible);break
 check('real_unit_boundary_found',any(x['type']=='unit_separation' for x in boundaries))
 master=pd.read_csv(entry['datasets']['security_master'],keep_default_na=False)
 adr=master.loc[master.category.str.startswith('ADR')&master.exchange.eq('NASDAQ')&master.firstpricedate.lt('2020-01-31')&master.lastpricedate.gt('2020-01-31')].iloc[0];q=u.query_at('2020-01-31',security_ids=['SHARADAR:'+str(adr.permaticker)]).iloc[0]
 boundaries.append({'type':'ADR','security_id':q.security_id,'category':q.category_snapshot,'reason':q.eligibility_reason});check('ADR_not_guessed_ordinary',not q.eligible and q.eligibility_reason=='UNKNOWN_FOREIGN_CERTIFICATE_TYPE')
 for day in ['2023-10-12','2023-10-13']:
  q=u.query_at(day,security_ids=['SHARADAR:198850']).iloc[0];boundaries.append({'type':'last_trade_inclusive','security_id':q.security_id,'date':day,'eligible':bool(q.eligible),'reason':q.eligibility_reason})
 check('last_trade_day_inclusive',boundaries[-2]['eligible'] and boundaries[-1]['reason']=='AFTER_SOURCE_LAST_TRADE_EXIT')
 put('delayed_qualification_qc.json',{'status':'PASS_CONDITIONAL_DATE_STATE','source_classes':21052,'canonical_qualified':489882,'delayed_qualified':489677,'added':201,'removed':406,'intersection':489476,'real_clocks':clock_records,
  'period_guard_issue':'QR-DELAY-PERIOD-001 fixed behavior freshly observed;controller decides closure','boundaries':boundaries,'not_original_disclosure_PIT':True,'no_new_universe_file_rebuilt':True})
 event('actual delayed qualification and boundaries checked','PASS_CONDITIONAL','delayed_qualification_qc.json')
 # Full existing vendor panel independent checkpoint selection;no raw daily full scan.
 panel=pd.read_parquet(vendor/'vendor_size_panel.parquet');cp=pd.read_parquet(vendor/'latest_interval_checkpoint.parquet')
 ids=np.sort(eligible.permaticker.unique());months=np.sort(eligible.score_month.unique());nmonths=len(months)
 check('vendor_exact_full_keys',len(panel)==489882 and not panel.duplicated(['score_month','permaticker']).any() and set(zip(panel.score_month,panel.permaticker))==set(zip(eligible.score_month,eligible.permaticker)))
 check('vendor_canonical_clock',all(pd.Timestamp(x)+pd.Timedelta(seconds=1)==y for x,y in zip(panel.eligibility_asof_utc,panel.score_at)))
 matrix=np.full((len(ids),nmonths),-1,dtype='int64');flat=cp.cell_index.to_numpy(dtype='int64');matrix.flat[flat]=np.arange(len(cp))
 # Carry checkpoint row positions along each security;only earlier score intervals.
 carried=np.maximum.accumulate(matrix,axis=1);ipos=np.searchsorted(ids,panel.permaticker);mpos=np.searchsorted(months,panel.score_month);chosen=carried[ipos,mpos];has=chosen>=0
 selected=cp.iloc[np.maximum(chosen,0)].reset_index(drop=True)
 check('vendor_source_ordinal_matches_checkpoint',np.array_equal(panel.source_row_id.fillna(-1).to_numpy(dtype='int64'),np.where(has,selected.source_row_id,-1)))
 expected_dates=pd.to_datetime(selected.source_day,unit='D');source_dates=panel.source_date
 check('vendor_source_dates_match_checkpoint',all(a==b for a,b in zip(source_dates[has],expected_dates[has])))
 nextclose=cal.set_index('session_date').close_at.shift(-1);expected_available=expected_dates.map(nextclose)
 check('vendor_actual_session_available',all(a==b for a,b in zip(panel.source_available_at[has],expected_available[has])))
 check('vendor_not_future',panel.loc[has,'source_available_at'].le(panel.loc[has,'score_at']).all())
 sourcepos=np.searchsorted(days,expected_dates.to_numpy(dtype='datetime64[D]'),side='right')-1;scorepos=np.searchsorted(days,panel.score_at.dt.tz_convert('America/New_York').dt.tz_localize(None).to_numpy(dtype='datetime64[D]'),side='right')-1
 age=scorepos-sourcepos;check('vendor_age_session_units',np.array_equal(panel.source_age_sessions[has].to_numpy(dtype='int64'),age[has]))
 num=selected.marketcap_numeric.to_numpy();good=np.isfinite(num)&(num>0);budget=age<=10;usable=has&good&budget
 expected_value=np.where(usable,num*1000000,np.nan);value=panel.vendor_reported_marketcap_snapshot_USD.to_numpy()
 check('vendor_all_units_and_nulls',np.allclose(value,expected_value,rtol=1e-13,atol=1e-8,equal_nan=True))
 reasons=np.where(~has,'NO_AVAILABLE_SOURCE_ROW',np.where(~budget,'SOURCE_ROW_STALE',np.where(~good,'INVALID_VENDOR_MARKETCAP','')))
 check('vendor_all_missing_reasons',np.array_equal(panel.missing_reason.to_numpy(),reasons))
 # Compare complete reason counts.
 actual_missing=panel.loc[panel.missing_reason.ne(''),'missing_reason'].value_counts().to_dict()
 check('vendor_missing_counts',sorted(actual_missing.values())==[50,70,9140] and int(usable.sum())==480622)
 check('vendor_no_class_firm_or_PIT_claim',not panel.strict_PIT_vintage_verified.any() and panel.historical_industry.isna().all() and panel.me_scope.eq('VENDOR_REPORTED_SNAPSHOT_NOT_CERTIFIED_CLASS_OR_FIRM_ME').all())
 late=panel.source_lastupdated.gt(panel.score_at.dt.tz_localize(None).dt.normalize()).fillna(False)
 check('vendor_late_update_warning',late.equals(panel.late_lastupdated_warning))
 # Exact raw row ordinal lookup:read only distinct selected row groups and four fields.
 source=Path(vm['source']['path']);pf=pq.ParquetFile(source);offsets=np.r_[0,np.cumsum([pf.metadata.row_group(i).num_rows for i in range(pf.num_row_groups)])]
 samples=pd.concat([panel.loc[usable].iloc[[0,50000,200000,400000]],panel.loc[panel.missing_reason.ne('')&panel.source_row_id.notna()].groupby('missing_reason').head(1)]).drop_duplicates('source_row_id')
 raw_cache={};raw_checks=[]
 for row in samples.itertuples():
  ordinal=int(row.source_row_id);group=int(np.searchsorted(offsets,ordinal,side='right')-1)
  if group not in raw_cache:raw_cache[group]=pf.read_row_group(group,columns=['ticker','date','lastupdated','marketcap']).to_pandas()
  original=raw_cache[group].iloc[ordinal-offsets[group]]
  check('vendor_raw_ticker_'+str(ordinal),original.ticker==row.source_ticker)
  check('vendor_raw_date_'+str(ordinal),pd.Timestamp(original.date)==row.source_date)
  check('vendor_raw_marketcap_'+str(ordinal),str(original.marketcap)==str(row.source_marketcap_millions))
  mapped=master.loc[master.ticker.eq(original.ticker),'permaticker'];check('vendor_raw_exact_class_'+str(ordinal),len(mapped)==1 and int(mapped.iloc[0])==row.permaticker)
  if pd.notna(row.vendor_reported_marketcap_snapshot_USD):check('vendor_decimal_units_'+str(ordinal),abs(Decimal(str(row.vendor_reported_marketcap_snapshot_USD))-Decimal(str(original.marketcap))*Decimal('1000000'))<Decimal('0.00001'))
  raw_checks.append({'source_row_id':ordinal,'row_group':group,'permaticker':row.permaticker,'source_date':str(row.source_date),'marketcap_source_millions':str(original.marketcap),'snapshot_USD':None if pd.isna(row.vendor_reported_marketcap_snapshot_USD) else row.vendor_reported_marketcap_snapshot_USD,'missing_reason':row.missing_reason,'status':'PASS'})
 put('vendor_size_qc.json',{'status':'PASS_CANONICAL_VENDOR_SNAPSHOT_ONLY','keys':len(panel),'usable':int(usable.sum()),'missing_counts':actual_missing,'checkpoint_rows':len(cp),'checkpoint_selected_source_keys_checked':int(has.sum()),'late_lastupdated_warning_rows':int(late.sum()),'raw_exact_samples':raw_checks,'raw_row_groups_read':len(raw_cache),'raw_source_full_scans_this_batch':0,'prior_build_scans':vm['source_scan_count'],'prior_failure_retained':vm['previous_scan_failed_after_source_read'],'checkpoint_proof_limit':'checkpoint selection and output verified;source-wide latest extraction reused from frozen build plus exact original samples,not independently rescanned','delayed_clock':'WAIT_SCOPE:canonical panel/checkpoint cannot certify newest source at later clocks','strict_vintage_and_exact_ME':'WAIT_SCOPE:not claimed'})
 event('full489882 vendor snapshot panel checked','PASS_CANONICAL_ONLY','vendor_size_qc.json')
 # Industry is not manufactured from current labels or assumed complete SIC history.
 sic=pd.read_csv(DER/'sic_intervals_vendor_reconstruction.csv',keep_default_na=False);events=pd.read_csv(DER/'paired_historical_events.csv',keep_default_na=False)
 put('industry_qc.json',{'status':'WAIT_SCOPE_FOR_UNCONDITIONAL_HISTORICAL_INDUSTRY','sic_intervals':len(sic),'source_native_ids':int(sic.permaticker.nunique()),'missing_sic_intervals':int(sic.sic_code.eq('').sum()),'assumptions':sic.assumption.value_counts().to_dict(),'paired_events_columns':list(events.columns),'current_labels_not_backfilled':True,'all_panel_historical_industry_null':bool(panel.historical_industry.isna().all()),'approved_use':'vendor SIC reconstruction only as conditional metadata/eligibility proxy with original reasons;not historical named industry attribution','needed':'historical effective industry taxonomy plus availability/version evidence;no new acquisition authorized'})
 # Public consumer behavior at clock/key boundaries.
 d=storemod.read_security(store,199059);probe=d.loc[pd.to_datetime(d.date).eq(pd.Timestamp('2020-08-28'))].iloc[0];clock=probe.available_at
 before=prices_asof(199059,clock-pd.Timedelta(seconds=1),start='2020-08-28',end='2020-08-28');at=prices_asof('199059',clock,start='2020-08-28',end='2020-08-28')
 check('consumer_quote_before_available_excluded',before.empty);check('consumer_quote_exact_available_included',len(at)==1 and at.purpose_field_quality_ready.all())
 for label,call in [('fraction_id',lambda:prices_asof(199059.5,clock)),('naive_clock',lambda:prices_asof(199059,'2020-09-01')),('duplicate_qualification_id',lambda:qualification_at(clock,period_id='202008',permatickers=[199059,'199059'])),('vendor_delayed_clock',lambda:vendor_size_snapshot(202008,as_of='2020-09-01T20:00:01Z'))]:
  try:call()
  except ValueError:check('consumer_rejects_'+label,True)
  else:raise AssertionError(label)
 bar=bars_asof(199059,'2020-08-31T20:00:01Z','monthly',start='2020-01-01');check('consumer_unavailable_month_excluded',not (bar.period_end.astype(str).str.startswith('2020-08')).any())
 # Artificial data-only perturbations are explicitly separate from real observations.
 fixture=rawcase.loc[rawcase.ticker.eq('MSFT')&rawcase.date.between('2023-11-20','2023-11-24')].sort_values('date').copy()
 fixture.attrs.update(input_kind='daily',daily_source_complete=True,source_path='ARTIFICIAL_PERTURBATION_OF_REAL_BAR_FOR_QA_ONLY')
 removed=fixture.drop(fixture.index[1]).copy();removed.attrs=fixture.attrs.copy()
 missing=agg.aggregate_bars(removed,cal,'weekly',snapshot_id=sm['snapshot_id'],data_through_session='2023-11-24',signal_at='2023-11-28T21:00:01Z')
 check('fixture_missing_session_not_compressed',len(missing)==1 and not missing.complete.any() and not missing.signal_usable.any())
 zero=fixture.copy();zero.volume=0;zero.attrs=fixture.attrs.copy()
 zr=agg.aggregate_bars(zero,cal,'weekly',snapshot_id=sm['snapshot_id'],data_through_session='2023-11-24',signal_at='2023-11-28T21:00:01Z')
 check('fixture_zero_volume_retained',len(zr)==1 and zr.complete.all() and zr.volume.eq(0).all())
 put('perturbation_checks.json',{'status':'PASS','artificial':True,'not_source_data':True,'missing_session':'incomplete and not signal usable','zero_volume':'observation retained,not execution proof'})
 check('consumer_vendor_read_actual',len(vendor_size_snapshot(202008,permaticker='199059'))==1)
 check('all_frozen_inputs_unchanged',all(sha(p)==v['sha256'] and Path(p).stat().st_mtime_ns==v['mtime_ns'] for p,v in frozen.items()))
 put('boundary_checks.json',{'status':'PASS','checks':{k:v for k,v in checks.items() if k.startswith('consumer_') or 'guard' in k or 'boundary' in k},'actual_quote_clock':str(clock),'future_quote_at_clock_excluded':len(before)==0,'source_unit_policy_unchanged':True})
 put('validation.json',{'status':'PASS_WITH_PURPOSE_LIMITS','checks':checks,'check_count':len(checks),'frozen_inputs_unchanged':True,'new_factor_values':False,'effect_tests':False,'raw_daily_full_scans':0,'local_source_values_not_modified':True})
 event('all B5 local checks completed','PASS_WITH_PURPOSE_LIMITS','validation.json')

if __name__=='__main__':main()
