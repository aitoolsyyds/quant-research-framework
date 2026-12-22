"""Reproduce all canonical month-end keys, then rebuild the full universe at delayed close clocks."""
from pathlib import Path
from collections import Counter,defaultdict
from datetime import datetime,timezone
import hashlib,json,sys
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from universe import ROOT,SOURCE,ENTRY,HistoricalUniverse,COMPARE_COLUMNS,OUTPUT_COLUMNS

def sha(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  while b:=f.read(1024*1024):h.update(b)
 return h.hexdigest()
def ref(p):return {'path':str(Path(p).resolve()),'bytes':Path(p).stat().st_size,'sha256':sha(p)}
def dump(p,obj):Path(p).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def normalized(v):return v.item() if isinstance(v,np.generic) else v
def add_rows(h,rows):
 text=''.join(json.dumps([normalized(v) for v in row],ensure_ascii=False,separators=(',',':'))+'\n' for row in rows);h.update(text.encode())
def digest_frame(frame):
 h=hashlib.sha256();add_rows(h,frame[COMPARE_COLUMNS].itertuples(index=False,name=None));return h.hexdigest()

def main():
 if (ROOT/'delayed_eligibility.parquet').exists():raise FileExistsError('fixed output exists; use a fresh version directory for reproduction')
 u=HistoricalUniverse();canonical=Path(u.interface['datasets']['eligibility'])
 if '/review_batch_v2/' not in str(canonical):raise ValueError('v1 monthly grid forbidden')
 source_paths=u.source_paths+[canonical,Path(u.interface['datasets']['schedule']),SOURCE/'review_batch_v2/manifest.json',SOURCE/'review_batch_v2_1/manifest.json',SOURCE/'review_batch_v1_manifest.json',SOURCE/'derived/historical_event_pair_issues.json']
 initial={str(p):ref(p) for p in source_paths};dump(ROOT/'input_bindings.json',initial)
 source_manifest=json.loads((SOURCE/'review_batch_v2/manifest.json').read_text());e=next(x for x in source_manifest['artifacts'] if x['path']==str(canonical))
 assert initial[str(canonical)]['sha256']==e['sha256']
 calendar=u.calendar;raw_schedule=pd.read_csv(u.interface['datasets']['schedule'],dtype={'score_month':str})
 schedule=[]
 for r in raw_schedule.itertuples(index=False):
  day=r.last_month_session;next_session=calendar.loc[calendar.session_date.gt(day)].iloc[0]
  delayed=next_session['close']+pd.Timedelta(seconds=1);execution=calendar.loc[calendar.open.gt(delayed)].iloc[0]
  schedule.append({'period_id':r.score_month,'clock_group_id':'High52_MaxRet_VolSD_delayed_close_v1:'+r.score_month,'canonical_membership_date':day,'canonical_membership_at':pd.Timestamp(r.last_month_session_close_utc).isoformat(),'canonical_score_at':(pd.Timestamp(r.last_month_session_close_utc)+pd.Timedelta(seconds=1)).isoformat(),'decision_date':next_session.session_date,'decision_session_open':next_session.open.isoformat(),'decision_session_close':next_session['close'].isoformat(),'signal_available_at':delayed.isoformat(),'earliest_execution_after_delayed_clock':execution.open.isoformat(),'decision_close_New_York':next_session['close'].tz_convert('America/New_York').isoformat(),'shared_factors':'High52;MaxRet;VolSD'})
 assert len(schedule)==192 and len({r['period_id'] for r in schedule})==192
 pd.DataFrame(schedule).to_csv(ROOT/'clock_schedule.csv',index=False);dump(ROOT/'clock_schedule.json',schedule)
 # One streaming pass over approved v2, never over the old v1 monthly grid or raw prices.
 reference={r['period_id']:hashlib.sha256() for r in schedule};reference_counts=Counter();reference_eligible=defaultdict(list);ever_monthend=set()
 for batch in pq.ParquetFile(canonical).iter_batches(batch_size=32768,columns=['score_month']+COMPARE_COLUMNS):
  buckets=defaultdict(list)
  for row in batch.to_pylist():
   period=str(row['score_month']);buckets[period].append([row[c] for c in COMPARE_COLUMNS]);reference_counts[period]+=1
   if row['eligible']:reference_eligible[period].append(row['permaticker']);ever_monthend.add(row['permaticker'])
  for period,rows in buckets.items():add_rows(reference[period],rows)
 baseline=[];baseline_eligible=0
 for r in schedule:
  period=r['period_id'];frame=u.query_at(r['canonical_membership_at'],period_id=period)
  actual=digest_frame(frame);expected=reference[period].hexdigest();ids=frame.loc[frame.eligible,'permaticker'].tolist()
  if len(frame)!=reference_counts[period] or len(frame)!=21052 or actual!=expected or ids!=reference_eligible[period]:raise ValueError('canonical month-end rule/key mismatch: '+period)
  baseline_eligible+=len(ids);baseline.append({'period_id':period,'source_denominator':len(frame),'eligible':len(ids),'ordered_all_17_field_source_digest':expected,'query_digest':actual,'all_core_fields_and_eligible_keys_exact':True})
  if len(baseline)%48==0:print(json.dumps({'phase':'canonical_reproduction','period':period,'verified_months':len(baseline)}),flush=True)
 assert sum(reference_counts.values())==4041984 and baseline_eligible==489882
 dump(ROOT/'baseline_reproduction.json',{'status':'PASS_EXACT_CANONICAL_V2_192_MONTH_REPRODUCTION','source_rows':4041984,'eligible_security_months':baseline_eligible,'source_classes':21052,'ever_canonical_monthend_eligible_classes':len(ever_monthend),'compared_fields':COMPARE_COLUMNS,'periods':baseline,'old_v1_monthly_grid_used':False,'price_presence_not_used_as_eligibility_gate':True})
 # Only after exact reproduction succeeds, evaluate the same predicates on each actual delayed decision day.
 writer=None;counts=[];changes=[];state_changes=[];delayed_ever=set();total=0;all_eligible=0;schema=None
 try:
  for r in schedule:
   period=r['period_id'];frame=u.query_at(r['signal_available_at'],period_id=period)
   old=u.query_at(r['canonical_membership_at'],period_id=period)
   assert len(frame)==len(old)==21052 and frame.security_id.equals(old.security_id)
   table=pa.Table.from_pandas(frame,preserve_index=False)
   if writer is None:schema=table.schema;writer=pq.ParquetWriter(ROOT/'delayed_eligibility.parquet',schema,compression='zstd')
   writer.write_table(table.cast(schema))
   previous=set(old.loc[old.eligible,'security_id']);current=set(frame.loc[frame.eligible,'security_id']);added=current-previous;removed=previous-current;common=current&previous
   delayed_ever.update(int(s.split(':')[-1]) for s in current);all_eligible+=len(current);total+=len(frame)
   counts.append({'period_id':period,'canonical_date':r['canonical_membership_date'],'decision_date':r['decision_date'],'signal_available_at':r['signal_available_at'],'source_denominator':len(frame),'canonical_eligible':len(previous),'delayed_eligible':len(current),'added':len(added),'removed':len(removed),'common_eligible':len(common),'unchanged_eligibility_flags':21052-len(added)-len(removed),'delayed_unknown':int(frame.eligibility_unknown.sum()),'paired_subset_eligible':int(frame.paired_subset_eligible.sum()),'transition_uncertain_rows':int(frame.transition_adjacent_session_uncertainty.sum()),'eligible_transition_uncertain':int((frame.eligible&frame.transition_adjacent_session_uncertainty).sum())})
   by_old=old.set_index('security_id');by_new=frame.set_index('security_id')
   mask=old.eligible.ne(frame.eligible)|old.eligibility_reason.ne(frame.eligibility_reason)|old.exchange_reconstructed.ne(frame.exchange_reconstructed)|old.sic_reconstructed.ne(frame.sic_reconstructed)
   for sid in frame.loc[mask,'security_id']:
    a=by_old.loc[sid];b=by_new.loc[sid];support=u.source_events_between(sid,r['canonical_membership_date'],r['decision_date'])
    record={'period_id':period,'security_id':sid,'ticker_canonical_source_alias':b.ticker_canonical,'change':'ADDED' if sid in added else 'REMOVED' if sid in removed else 'STATE_CHANGED_WITH_SAME_ELIGIBILITY','canonical_date':r['canonical_membership_date'],'decision_date':r['decision_date'],'old_eligible':bool(a.eligible),'new_eligible':bool(b.eligible),'old_reason':a.eligibility_reason,'new_reason':b.eligibility_reason,'old_venue':a.exchange_reconstructed,'new_venue':b.exchange_reconstructed,'old_sic':a.sic_reconstructed,'new_sic':b.sic_reconstructed,'life_start_date':b.life_start_date,'last_trade_exit_date':b.last_trade_exit_date,'paired_history':bool(b.venue_has_paired_history_events),'transition_uncertainty':bool(b.transition_adjacent_session_uncertainty),'source_events':json.dumps(support,ensure_ascii=False,separators=(',',':')),'new_venue_source_line':None if pd.isna(b.exchange_interval_source_line) else int(b.exchange_interval_source_line),'new_sic_source_line':None if pd.isna(b.sic_interval_source_line) else int(b.sic_interval_source_line)}
    state_changes.append(record)
    if sid in added or sid in removed:
     if not support:raise ValueError('changed membership has no explicit source boundary evidence: '+sid+' '+period)
     changes.append(record)
   if len(counts)%24==0:
    dump(ROOT/'progress.json',{'phase':'delayed_query','last_complete_period':period,'rows':total,'eligible':all_eligible});print(json.dumps({'phase':'delayed_query','period':period,'rows':total,'eligible':all_eligible}),flush=True)
 finally:
  if writer:writer.close()
 assert total==4041984 and len(counts)==192
 pd.DataFrame(counts).to_csv(ROOT/'coverage_by_period.csv',index=False);pd.DataFrame(changes).to_csv(ROOT/'membership_changes.csv',index=False);pd.DataFrame(state_changes).to_csv(ROOT/'state_changes.csv',index=False)
 new_classes=delayed_ever-ever_monthend
 dump(ROOT/'full_master_coverage.json',{'source_master_classes':21052,'canonical_ever_eligible_classes':len(ever_monthend),'delayed_ever_eligible_classes':len(delayed_ever),'delayed_eligible_never_canonical_monthend':[f'SHARADAR:{i}' for i in sorted(new_classes)],'pretrimmed_to_ever_monthend_eligible':False,'all_rows_per_period':21052})
 for path,binding in initial.items():assert sha(path)==binding['sha256']
 rules={'version':'v2_predicates_arbitrary_date_delayed_clock_v1','source_predicates_unchanged':True,'eligibility_date':'America/New_York date at supplied clock; same-session effective-date policy; not intraday disclosure-known-at','delayed_clock':'first exchange session strictly after canonical last-month session, its actual close+1 second','inclusive_last_trade':True,'venue_interval_end':'inclusive','sic_interval_end':'exclusive','transition_uncertainty':'any bound source event from preceding to following exchange session inclusive; flag only, no new primary eligibility gate','paired_flag':'original all-snapshot exchange-event-history flag preserved; extra valid-pair and unpaired-history fields explicit; not proof event was known at decision','category_and_REIT':'original static common category with explicit unit history, ADR unknown and historical SIC6798 proxy; not comprehensive legal classification','source_assumptions':u.interface['membership_assumptions'],'not_strict_PIT':['vendor effective/estimated dates do not establish original disclosure or delivery times','last-listed metadata/no omitted exchange events and static SIC no-change reconstruction remain conditional','chain quality/paired flags can reflect complete source snapshot history, not only announcements then known'],'future_holding_rule':'eligibility at decision does not shorten future holdings or replace terminal-rights handling','no_factor_label_or_outcome_computation':True,'one_clock_group_for':['High52','MaxRet','VolSD']};dump(ROOT/'rules.json',rules)
 manifest={'status':'DELAYED_UNIVERSE_BUILT_PENDING_INDEPENDENT_VALIDATION','source_entry':ref(ENTRY),'input_bindings':ref(ROOT/'input_bindings.json'),'canonical_reproduction':ref(ROOT/'baseline_reproduction.json'),'rules':ref(ROOT/'rules.json'),'data':ref(ROOT/'delayed_eligibility.parquet'),'schedule':ref(ROOT/'clock_schedule.json'),'periods':192,'source_rows':total,'source_classes':21052,'delayed_eligible_security_periods':all_eligible,'added_membership_events':sum(x['added'] for x in counts),'removed_membership_events':sum(x['removed'] for x in counts),'never_monthend_eligible_delayed_classes':len(new_classes),'code':[ref(ROOT/n) for n in ['universe.py','legacy_v2_rule.py','extract_v2_rule.py','build_delivery.py']],'source_files_unchanged':True,'no_v1_monthly_qualification_used':True,'no_factors_labels_or_effects':True,'command':f'{sys.executable} {Path(__file__)}'};dump(ROOT/'manifest.json',manifest)
 print(json.dumps({k:manifest[k] for k in ['status','periods','source_rows','delayed_eligible_security_periods','added_membership_events','removed_membership_events','never_monthend_eligible_delayed_classes']},ensure_ascii=False))
if __name__=='__main__':main()
