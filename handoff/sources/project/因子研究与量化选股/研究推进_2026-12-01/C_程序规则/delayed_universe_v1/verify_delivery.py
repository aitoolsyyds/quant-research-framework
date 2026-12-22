"""Independent vector classification, full key/clock checks, small real boundaries; no factors/effects."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
import bisect,hashlib,json,sys,subprocess
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from universe import ROOT,HistoricalUniverse,COMPARE_COLUMNS

def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  while b:=f.read(1024*1024):h.update(b)
 return h.hexdigest()
def ref(p):return {'path':str(Path(p).resolve()),'bytes':Path(p).stat().st_size,'sha256':sha(p)}
def dump(p,obj):Path(p).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')

def expected_reasons(frame,u,day):
 ticker=frame.ticker_canonical;master={r['ticker']:r for r in u.master}
 separated={t:min([v for v in r['common_unit_separation_dates'].split(';') if v],default='') for t,r in u.life.items()}
 sep=ticker.map(separated);category=frame.category_snapshot
 tests=[day<frame.life_start_date,frame.last_trade_exit_date.ne('')&(day>frame.last_trade_exit_date),ticker.isin(u.venue_bad),frame.exchange_interval_source_line.isna(),frame.exchange_reconstructed.ne('NASDAQ'),category.str.contains('Preferred',regex=False)|~category.str.contains('Common Stock',regex=False),category.str.startswith('ADR'),frame.permaticker.isin(u.unit_perms),sep.ne('')&(day<sep),ticker.isin(u.sic_bad)|frame.sic_reconstructed.eq(''),frame.sic_reconstructed.eq('6798'),ticker.map({t:r['isdelisted'] for t,r in master.items()}).eq('Y')&frame.last_trade_exit_date.eq('')&(day>ticker.map({t:r['lastpricedate'] for t,r in master.items()}))]
 reasons=['BEFORE_SOURCE_LISTED_OR_INITIATED_ANCHOR','AFTER_SOURCE_LAST_TRADE_EXIT','UNKNOWN_EXCHANGE_CHAIN_CONFLICT','UNKNOWN_LEFT_CENSORED_VENUE','NOT_NASDAQ_AT_MONTH_END','EXCLUDED_NONCOMMON_CATEGORY','UNKNOWN_FOREIGN_CERTIFICATE_TYPE','EXCLUDED_EXPLICIT_UNIT_SECURITY','UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION','UNKNOWN_HISTORICAL_SIC_REIT_SCREEN','EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY','UNKNOWN_UNDATED_EXIT_AFTER_PRICE_COVERAGE']
 return pd.Series(np.select([x.to_numpy(dtype=bool,na_value=False) for x in tests],reasons,default='ELIGIBLE_VENDOR_RECONSTRUCTION'),index=frame.index)

def independently_active(intervals,day,endfield):
 rows=[r for r in intervals if r['start_date']<=day and (not r[endfield] or day<=r[endfield] if endfield=='end_date_inclusive' else not r[endfield] or day<r[endfield])]
 if len(rows)>1:raise AssertionError('source intervals overlap')
 return rows[0] if rows else None

def main():
 u=HistoricalUniverse();manifest=json.loads((ROOT/'manifest.json').read_text());schedule=json.loads((ROOT/'clock_schedule.json').read_text());baseline=json.loads((ROOT/'baseline_reproduction.json').read_text())
 assert baseline['status']=='PASS_EXACT_CANONICAL_V2_192_MONTH_REPRODUCTION' and baseline['source_rows']==4041984 and baseline['eligible_security_months']==489882
 bindings=json.loads((ROOT/'input_bindings.json').read_text())
 for p,e in bindings.items():assert sha(p)==e['sha256']
 assert not any('/derived/monthly_eligibility_native.parquet' in p and '/review_batch_v2/' not in p for p in bindings)
 canonical=Path(u.interface['datasets']['eligibility']);old_sets=defaultdict(set);source_counts=Counter()
 for batch in pq.ParquetFile(canonical).iter_batches(batch_size=32768,columns=['score_month','security_id','eligible']):
  for row in batch.to_pylist():
   period=str(row['score_month']);source_counts[period]+=1
   if row['eligible']:old_sets[period].add(row['security_id'])
 dataset=pq.ParquetFile(ROOT/'delayed_eligibility.parquet');assert dataset.metadata.num_rows==4041984 and dataset.num_row_groups==192
 all_master=set(u.by_id);coverage=pd.read_csv(ROOT/'coverage_by_period.csv',dtype={'period_id':str}).set_index('period_id')
 master_by_ticker={r['ticker']:r for r in u.master};venue_rows={r['_source_line']:r for values in u.exchanges.values() for r in values};sic_rows={r['_source_line']:r for values in u.sics.values() for r in values}
 existing_keys=pq.ParquetFile(ROOT/'eligible_keys.parquet') if (ROOT/'eligible_keys.parquet').exists() else None
 eligible_writer=None;eligible_count=0;period_checks=[];unknown_count=0;transition_count=0;fresh_sets={}
 try:
  for index,record in enumerate(schedule):
   frame=dataset.read_row_group(index).to_pandas();period=record['period_id'];day=record['decision_date'];signal=pd.Timestamp(record['signal_available_at'])
   assert len(frame)==21052==source_counts[period] and frame.security_id.is_unique and set(frame.security_id)==all_master
   assert frame.period_id.eq(period).all() and frame.decision_date.eq(day).all() and frame.decision_at.eq(signal.isoformat()).all()
   assert not frame.strict_known_at_proven.any() and not frame.label_availability_filters_membership.any() and frame.last_trade_session_inclusive.all()
   expected=expected_reasons(frame,u,day);assert expected.eq(frame.eligibility_reason).all()
   assert expected.eq('ELIGIBLE_VENDOR_RECONSTRUCTION').eq(frame.eligible).all() and expected.str.startswith('UNKNOWN_').eq(frame.eligibility_unknown).all()
   for prefix,lookup,endfield,valuefield,output in [('exchange',venue_rows,'end_date_inclusive','exchange','exchange_reconstructed'),('sic',sic_rows,'end_date_exclusive','sic_code','sic_reconstructed')]:
    for row in frame[[prefix+'_interval_source_line',prefix+'_interval_start',prefix+'_interval_end_inclusive' if prefix=='exchange' else prefix+'_interval_end_exclusive',output]].itertuples(index=False,name=None):
     line,start,end,value=row
     if pd.isna(line):assert start==end==value=='';continue
     source=lookup[int(line)];assert source['start_date']==start and source[endfield]==end and start<=day
     assert not end or (day<=end if endfield=='end_date_inclusive' else day<end)
     expected_value=source[valuefield]
     if prefix=='sic':
      try:expected_value=str(int(Decimal(expected_value)))
      except Exception:expected_value=''
     assert value==expected_value
   canonical_day=record['canonical_membership_date'];next_session=u.calendar.loc[u.calendar.session_date.gt(canonical_day)].iloc[0]
   assert next_session.session_date==day and next_session['close']+pd.Timedelta(seconds=1)==signal
   assert u.calendar.loc[u.calendar.open.gt(signal)].open.min()==pd.Timestamp(record['earliest_execution_after_delayed_clock'])
   previous=old_sets[period];current=set(frame.loc[frame.eligible,'security_id']);fresh_sets[period]=current
   c=coverage.loc[period];assert (len(current),len(current-previous),len(previous-current),len(current&previous))==(int(c.delayed_eligible),int(c.added),int(c.removed),int(c.common_eligible))
   flags=frame.eligible & frame.venue_has_paired_history_events;assert flags.eq(frame.paired_subset_eligible).all()
   for r in frame.loc[frame.transition_adjacent_session_uncertainty,['transition_source_events','transition_window_start','transition_window_end']].itertuples(index=False):
    events=json.loads(r.transition_source_events);assert events and all(r.transition_window_start<=e['date']<=r.transition_window_end for e in events)
   keyframe=frame.loc[frame.eligible,['period_id','security_id','permaticker','decision_date','decision_at','paired_subset_eligible','transition_adjacent_session_uncertainty']].copy();keyframe['clock_group_id']=record['clock_group_id']
   table=pa.Table.from_pandas(keyframe,preserve_index=False)
   if existing_keys is not None:
    assert existing_keys.read_row_group(index).equals(table,check_metadata=False)
   else:
    if eligible_writer is None:eligible_writer=pq.ParquetWriter(ROOT/'eligible_keys.parquet',table.schema,compression='zstd')
    eligible_writer.write_table(table)
   eligible_count+=len(keyframe);unknown_count+=int(frame.eligibility_unknown.sum());transition_count+=int(frame.transition_adjacent_session_uncertainty.sum())
   period_checks.append({'period_id':period,'full_master_and_unique_keys':True,'all_vector_reason_rules_match':True,'all_selected_interval_bounds_and_values_match':True,'real_delayed_clock_and_next_open_match':True,'source_denominator':21052,'eligible':len(current)})
   if len(period_checks)%48==0:print(json.dumps({'phase':'independent_full_readback','periods':len(period_checks),'eligible':eligible_count}),flush=True)
 finally:
  if eligible_writer:eligible_writer.close()
 assert len(period_checks)==192 and eligible_count==manifest['delayed_eligible_security_periods']==489677
 # Actual changes all have explicit source-boundary records, with no invented event terms.
 changes=pd.read_csv(ROOT/'membership_changes.csv',dtype={'period_id':str});assert len(changes)==607
 for row in changes.itertuples(index=False):
  assert json.loads(row.source_events)==u.source_events_between(row.security_id,row.canonical_date,row.decision_date)
  assert (row.security_id in fresh_sets[row.period_id])==bool(row.new_eligible)
 # Independently select real event-boundary examples from source records, not hypothetical returns.
 examples=[];selected=set()
 for wanted in ['listed','last_trade_inclusive','exchange','sicchange','unit_separation']:
  candidates=[(sid,e) for sid,r in u.by_id.items() for e in u.events[r['ticker']] if e['type']==wanted and '2010-01-01'<=e['date']<='2025-12-31']
  preferred={(r.security_id,e['date'],e['type']) for r in changes.itertuples(index=False) for e in json.loads(r.source_events)}
  candidates.sort(key=lambda item:(item[0],item[1]['date'],item[1]['type']) not in preferred)
  for sid,event in candidates:
   if (sid,event['date']) in selected:continue
   r=u.by_id[sid]
   if r['ticker'] in u.venue_bad or r['ticker'] in u.sic_bad:continue
   index=bisect.bisect_left(u.session_dates,event['date']);dates=[u.session_dates[index-1],event['date'],u.session_dates[bisect.bisect_right(u.session_dates,event['date'])]]
   points=[]
   for day in dates:
    actual=u.query_at(day,security_ids=[sid]).iloc[0]
    venue=independently_active(u.exchanges[r['ticker']],day,'end_date_inclusive');sic=independently_active(u.sics[r['ticker']],day,'end_date_exclusive')
    assert actual.exchange_reconstructed==(venue['exchange'] if venue else '')
    try:sic_value=str(int(Decimal(sic['sic_code']))) if sic else ''
    except Exception:sic_value=''
    assert actual.sic_reconstructed==sic_value
    expected=expected_reasons(u.query_at(day,security_ids=[sid]),u,day).iloc[0];assert actual.eligibility_reason==expected
    points.append({'date':day,'eligible':bool(actual.eligible),'reason':actual.eligibility_reason,'venue':actual.exchange_reconstructed,'sic':actual.sic_reconstructed,'last_trade_exit_date':actual.last_trade_exit_date,'transition_uncertainty':bool(actual.transition_adjacent_session_uncertainty)})
   examples.append({'security_id':sid,'event':event,'before_on_after':points,'status':'PASS_INDEPENDENT_INTERVAL_AND_DATE_BOUNDARY_CHECK','strict_known_at_claim':False});selected.add((sid,event['date']));break
 assert len(examples)==5
 dump(ROOT/'real_event_boundaries.json',{'status':'PASS_5_REAL_SOURCE_BOUNDARIES','examples':examples,'scope':'same-source effective-date checks, not independent legal transaction timing or original disclosure known-at certification'})
 # Use the already installed board calendar environment, without installing or downloading anything.
 native_executable=ROOT.parents[2]/'.venv/bin/python'
 proc=subprocess.run([str(native_executable),'-B',str(ROOT/'verify_calendar_native.py')],capture_output=True,text=True)
 if proc.returncode:raise RuntimeError('native calendar check failed: '+proc.stderr[-2000:])
 calendar_result=json.loads((ROOT/'calendar_checks.json').read_text());assert len(calendar_result['examples'])==4
 for path,e in bindings.items():assert sha(path)==e['sha256']
 result={'status':'PASS_DELAYED_UNIVERSE_CONDITIONAL_DATE_STATE_SCOPE','periods':192,'source_rows':4041984,'source_classes':21052,'canonical_eligible_reproduced':489882,'delayed_eligible':eligible_count,'added':int(coverage.added.sum()),'removed':int(coverage.removed.sum()),'unchanged_eligible_intersection_sum':int(coverage.common_eligible.sum()),'unknown_state_rows':unknown_count,'transition_flagged_rows':transition_count,'all_17_canonical_fields_exact':True,'all_delayed_rules_independently_vector_checked':True,'all_interval_fields_and_actual_date_bounds_checked':True,'full_master_not_ever_eligible_subsample':True,'source_files_unchanged':True,'strict_original_known_at_proven':False,'no_factors_labels_or_effects_computed':True,'period_checks':period_checks,'command':f'{sys.executable} {Path(__file__)}'};dump(ROOT/'verification.json',result)
 manifest.update(status=result['status'],verification=ref(ROOT/'verification.json'),eligible_keys=ref(ROOT/'eligible_keys.parquet'),real_boundaries=ref(ROOT/'real_event_boundaries.json'),calendar_checks=ref(ROOT/'calendar_checks.json'),verification_code=ref(Path(__file__)))
 dump(ROOT/'manifest.json',manifest)
 print(json.dumps({k:v for k,v in result.items() if k not in ['period_checks','command']},ensure_ascii=False))
if __name__=='__main__':main()
