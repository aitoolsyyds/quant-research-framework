"""Date-state historical eligibility from approved v2 sources; not strict announcement-known-at PIT."""
from pathlib import Path
from collections import defaultdict
import bisect,csv,json,re
from datetime import date
import pandas as pd
from legacy_v2_rule import classify_v2
ROOT=Path(__file__).resolve().parent;BASE=ROOT.parents[3]
SOURCE=BASE/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01'
ENTRY=SOURCE/'review_batch_v2_1/batch_interface_v2_1.json'
COMPARE_COLUMNS=['security_id','permaticker','ticker_canonical','exchange_reconstructed','sic_reconstructed','category_snapshot','eligible','eligibility_unknown','eligibility_reason','life_start_date','life_start_evidence','last_trade_exit_date','last_trade_session_inclusive','label_availability_filters_membership','unconditional_current_exchange_backfill','venue_has_paired_history_events','venue_evidence_basis']
EXTRA_COLUMNS=['period_id','decision_date','decision_at','clock_precision','known_at_status','strict_known_at_proven','venue_has_valid_paired_history_events','known_unpaired_venue_event_history','paired_subset_eligible','transition_adjacent_session_uncertainty','transition_window_start','transition_window_end','transition_source_events','exchange_interval_start','exchange_interval_end_inclusive','exchange_interval_source_line','sic_interval_start','sic_interval_end_exclusive','sic_interval_source_line','life_source_line','legacy_reason_name_context']
OUTPUT_COLUMNS=COMPARE_COLUMNS+EXTRA_COLUMNS
BOOL_COLUMNS=['eligible','eligibility_unknown','last_trade_session_inclusive','label_availability_filters_membership','unconditional_current_exchange_backfill','venue_has_paired_history_events','strict_known_at_proven','venue_has_valid_paired_history_events','known_unpaired_venue_event_history','paired_subset_eligible','transition_adjacent_session_uncertainty']

def read_csv(path):
 with Path(path).open(newline='') as stream:
  out=[]
  for line,row in enumerate(csv.DictReader(stream),start=2):row['_source_line']=line;row['_source_path']=str(Path(path));out.append(row)
 return out

def split_dates(row,field):return [v for v in row[field].split(';') if v]

class HistoricalUniverse:
 def __init__(self):
  self.interface=json.loads(ENTRY.read_text());self.source_paths=[ENTRY,SOURCE/'review_batch_v2/build_membership_v2.py',SOURCE/'build_source_map.py']
  self.master=read_csv(self.interface['datasets']['security_master']);self.source_paths.append(Path(self.interface['datasets']['security_master']))
  self.by_id={f"SHARADAR:{int(r['permaticker'])}":r for r in self.master};by_ticker={r['ticker']:r for r in self.master}
  if len(self.master)!=21052 or len(self.by_id)!=21052 or len(by_ticker)!=21052:raise ValueError('complete original 21052-class source master required')
  self.exchanges=defaultdict(list);self.sics=defaultdict(list);self.events=defaultdict(list)
  for name,target in [('exchange_intervals_vendor_reconstruction.csv',self.exchanges),('sic_intervals_vendor_reconstruction.csv',self.sics)]:
   path=SOURCE/'derived'/name;self.source_paths.append(path)
   for r in read_csv(path):target[r['ticker']].append(r)
   for values in target.values():values.sort(key=lambda r:r['start_date'])
  path=SOURCE/'derived/listing_life_boundaries.csv';self.source_paths.append(path);self.life={r['ticker']:r for r in read_csv(path)}
  self.unit_perms={int(by_ticker[s]['permaticker']) for row in self.life.values() for s in row['prior_unit_tickers'].split(';') if s and s in by_ticker}
  sets={}
  for name in ['exchange_chain_issues.json','sic_chain_issues.json']:
   path=SOURCE/'derived'/name;self.source_paths.append(path);sets[name]={r['ticker'] for r in json.loads(path.read_text())}
  self.venue_bad=sets['exchange_chain_issues.json'];self.sic_bad=sets['sic_chain_issues.json']
  path=SOURCE/'derived/paired_historical_events.csv';self.source_paths.append(path);paired=read_csv(path)
  self.venue_changed={r['ticker'] for r in paired if r['event_family']=='exchange'}
  self.valid_venue_changed={r['ticker'] for r in paired if r['event_family']=='exchange' and r['pair_valid']=='True'}
  self.unpaired_venue={r['ticker'] for r in paired if r['event_family']=='exchange' and r['pair_valid']!='True'}
  for row in paired:
   self.events[row['ticker']].append({'date':row['date'],'type':row['event_family'],'from':row['from_value'],'to':row['to_value'],'pair_valid':row['pair_valid']=='True','source_path':row['_source_path'],'source_line':row['_source_line']})
  for r in self.master:
   life=self.life[r['ticker']]
   for field,kind in [('listed_dates','listed'),('initiated_dates','coverage_initiated'),('last_trade_exit_dates','last_trade_inclusive'),('common_unit_separation_dates','unit_separation')]:
    for day in split_dates(life,field):self.events[r['ticker']].append({'date':day,'type':kind,'source_path':life['_source_path'],'source_line':life['_source_line'],'source_field':field})
   if r['isdelisted']=='Y' and not life['last_trade_exit_dates'] and r['lastpricedate']:
    self.events[r['ticker']].append({'date':r['lastpricedate'],'type':'price_coverage_boundary_not_legal_exit','source_path':r['_source_path'],'source_line':r['_source_line'],'source_field':'lastpricedate'})
   self.events[r['ticker']].sort(key=lambda e:(e['date'],e['type']))
  self.calendar_path=Path(self.interface['calendar']['path']);self.source_paths.append(self.calendar_path)
  self.calendar=pd.read_csv(self.calendar_path);self.calendar['open']=pd.to_datetime(self.calendar.open,utc=True);self.calendar['close']=pd.to_datetime(self.calendar.close,utc=True)
  self.session_dates=self.calendar.session_date.tolist()
  if self.session_dates!=sorted(set(self.session_dates)):raise ValueError('calendar is not unique and ordered')

 def resolve_clock(self,as_of):
  if isinstance(as_of,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',as_of):
   day=pd.Timestamp(as_of).strftime('%Y-%m-%d');instant='';precision='DATE_ONLY_EXPLICIT_NO_INSTANT_CLAIM'
  else:
   stamp=pd.Timestamp(as_of)
   if stamp.tzinfo is None:raise ValueError('clock must be timezone-aware, or explicitly date-only YYYY-MM-DD')
   day=stamp.tz_convert('America/New_York').strftime('%Y-%m-%d');instant=stamp.tz_convert('UTC').isoformat();precision='AWARE_CLOCK_DATE_STATE_NOT_INTRADAY_KNOWN_AT'
  if day<self.session_dates[1] or day>self.session_dates[-2]:raise ValueError('query needs preceding and following sessions inside the bound calendar')
  i=bisect.bisect_left(self.session_dates,day);j=bisect.bisect_right(self.session_dates,day)
  return day,instant,precision,self.session_dates[i-1],self.session_dates[j]

 def query_at(self,as_of,*,period_id=None,security_ids=None):
  day,instant,precision,left,right=self.resolve_clock(as_of)
  if period_id is not None:
   if not isinstance(period_id,str) or not re.fullmatch(r'[0-9]{6}',period_id):raise ValueError('period_id must be an explicit canonical YYYYMM string, not inferred from delayed decision month')
   try:date(int(period_id[:4]),int(period_id[4:]),1)
   except ValueError as error:raise ValueError('period_id is not a valid calendar month: '+period_id) from error
  selected=self.master
  if security_ids is not None:
   ids=set(security_ids)
   if ids-set(self.by_id):raise KeyError('unknown native security IDs: '+str(sorted(ids-set(self.by_id))))
   selected=[r for r in self.master if f"SHARADAR:{int(r['permaticker'])}" in ids]
  records=[]
  for r in selected:
   v=classify_v2(r,self,day);sym=v['sym'];vr=v['vr'];sr=v['sr'];near=[e for e in self.events[sym] if left<=e['date']<=right]
   paired=sym in self.venue_changed
   records.append(dict(security_id=f"SHARADAR:{v['pid']}",permaticker=v['pid'],ticker_canonical=sym,exchange_reconstructed=v['venue'],sic_reconstructed=v['sic'],category_snapshot=v['category'],eligible=v['eligible'],eligibility_unknown=v['uncertain'],eligibility_reason=v['reason'],life_start_date=v['start'],life_start_evidence=v['lr']['start_evidence'],last_trade_exit_date=v['end'],last_trade_session_inclusive=True,label_availability_filters_membership=False,unconditional_current_exchange_backfill=False,venue_has_paired_history_events=paired,venue_evidence_basis='PAIRED_EXCHANGE_EVENTS_PLUS_LIFE' if paired else 'LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION',period_id=period_id or '',decision_date=day,decision_at=instant,clock_precision=precision,known_at_status='CONDITIONAL_DATE_STATE_RECONSTRUCTION_NOT_STRICT_RELEASE_PIT',strict_known_at_proven=False,venue_has_valid_paired_history_events=sym in self.valid_venue_changed,known_unpaired_venue_event_history=sym in self.unpaired_venue,paired_subset_eligible=v['eligible'] and paired,transition_adjacent_session_uncertainty=bool(near),transition_window_start=left,transition_window_end=right,transition_source_events=json.dumps(near,ensure_ascii=False,separators=(',',':')),exchange_interval_start=vr['start_date'] if vr else '',exchange_interval_end_inclusive=vr['end_date_inclusive'] if vr else '',exchange_interval_source_line=vr['_source_line'] if vr else None,sic_interval_start=sr['start_date'] if sr else '',sic_interval_end_exclusive=sr['end_date_exclusive'] if sr else '',sic_interval_source_line=sr['_source_line'] if sr else None,life_source_line=v['lr']['_source_line'],legacy_reason_name_context='reason applied at decision_date; legacy NOT_NASDAQ_AT_MONTH_END code retained unchanged'))
  frame=pd.DataFrame(records,columns=OUTPUT_COLUMNS)
  for col in BOOL_COLUMNS:frame[col]=frame[col].astype(bool)
  for col in ['permaticker','exchange_interval_source_line','sic_interval_source_line','life_source_line']:frame[col]=pd.array(frame[col],dtype='Int64')
  return frame

 def source_events_between(self,security_id,start,end):
  r=self.by_id[security_id]
  return [e for e in self.events[r['ticker']] if start<=e['date']<=end]
