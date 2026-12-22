"""Observed-alternative predicate proof only; no qualification source or factor output is changed."""
from pathlib import Path
from decimal import Decimal,InvalidOperation
from datetime import date,timedelta
from collections import Counter,defaultdict
from types import SimpleNamespace
from hashlib import sha256
import csv,io,json,zipfile,importlib.util,sys
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;ROOT=G.parent;DATA=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01';DER=DATA/'derived';RAW=ROOT/'研究数据/Sharadar全历史_2026-12-01';PIPE=ROOT/'本地自动流水线_2026-12-03';QUAL=PIPE/'history2_rolling_batches_v1/qualification_owned'
TARGET={'KEGX':199074,'IEP':124754,'DSPG':197519,'SKIN':632046,'XRX':199200,'MCOM':110365,'HGAS':632817,'SPEC':636527,'APGN':633153}
RELEVANT={'listed','initiated','delisted','spacunitseparation','exchangefrom','exchangeto','sicchangefrom','sicchangeto','tickerchangefrom','tickerchangeto'}
def pin(p):
 p=Path(p);assert p.resolve()==p and 'dependency_windows'not in p.name;b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):
 p=Path(r['path']);actual=pin(p);assert all(actual[k]==r[k]for k in ['path','bytes','sha256']);return p
def doc(p):return json.loads(Path(p).read_bytes())
def save(name,j):
 with(H/name).open('x')as f:json.dump(j,f,ensure_ascii=False,indent=2);f.write('\n')
class PhysicalLines:
 def __init__(self,stream):self.stream=stream;self.line=0;self.pending=[];self.digest=sha256();self.bytes=0
 def __iter__(self):return self
 def __next__(self):
  raw=self.stream.readline()
  if not raw:raise StopIteration
  self.line+=1;self.pending.append(raw);self.digest.update(raw);self.bytes+=len(raw);return raw.decode('utf-8-sig'if self.line==1 else'utf-8')
 def take(self):
  raw=b''.join(self.pending);start=self.line-len(self.pending)+1;self.pending=[];return dict(physical_line_start=start,physical_line_end=self.line,raw_sha256=sha256(raw).hexdigest(),raw_utf8=raw.decode('utf-8-sig'))
def scan(stream,label,select,keep_all=False):
 lines=PhysicalLines(stream);reader=csv.DictReader(lines);header=reader.fieldnames;header_witness=lines.take();allrows=[];selected=[];n=0
 for row in reader:
  n+=1;w=lines.take()
  if keep_all:allrows.append(row)
  if select(row):selected.append(dict(source=label,**w,row=row))
 return allrows,selected,dict(source=label,header=header,header_witness=header_witness,physical_lines=lines.line,records=n,uncompressed_bytes=lines.bytes,uncompressed_sha256=lines.digest.hexdigest())
def code(value):
 try:
  d=Decimal(str(value));assert d.is_finite()and d==d.to_integral_value();return str(int(d))
 except (InvalidOperation,ValueError,TypeError,AssertionError):return None

def predicate_certificate(values,target,normalizer=lambda x:x):
 normalized=[normalizer(v)for v in values];unknown=any(v is None or v==''for v in normalized);binary={v==target for v in normalized if v is not None and v!=''}
 return dict(values=list(values),normalized=normalized,all_values_known=not unknown,possible_predicate_values=sorted(binary),constant_false_proven=not unknown and bool(normalized)and binary=={False})
def interval(row,kind):
 end=row['end_date_inclusive']if kind=='venue'else row['end_date_exclusive'];return row['start_date'],(date.fromisoformat(end)+timedelta(days=1)).isoformat()if end and kind=='venue'else end

def main():
 for r in doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 audit=doc(G/'reference_pool_resolution_audit_v1/AUDIT.json');unknown=doc(G/'reference_pool_unknown_audit_v1/UNKNOWN_AUDIT.json');oldpins={r['path']:r for r in audit['pins']}
 for r in audit['pins']:checked(r)
 for r in doc(G/'reference_pool_CHNR_interval_closure_v1/CLOSURE.json')['pins']:checked(r)
 for r in unknown['input_pins']:checked(r)
 witnesses={};csvmeta={};tables={}
 for name in ['security_master_native.csv','listing_life_boundaries.csv','paired_historical_events.csv','exchange_intervals_vendor_reconstruction.csv','sic_intervals_vendor_reconstruction.csv']:
  p=DER/name
  with p.open('rb')as f:rows,selected,meta=scan(f,str(p),lambda r:r.get('ticker')in TARGET,keep_all=name in ['security_master_native.csv','listing_life_boundaries.csv'])
  tables[name]=rows if rows else[r['row']for r in selected];witnesses[name]=selected;csvmeta[name]=meta
 raw_meta={};raw_witness={}
 for table in ['tickers','actions']:
  p=RAW/'raw'/(table+'.zip');receipt=doc(RAW/'evidence'/(table+'.json'));assert receipt['status']=='DOWNLOADED'and pin(p)['sha256']==receipt['sha256']and p.stat().st_size==receipt['bytes']
  with zipfile.ZipFile(p)as z:
   member=z.getinfo(table+'.csv');assert len(z.infolist())==1 and receipt['members']==[dict(name=member.filename,bytes=member.file_size,crc32=member.CRC)]
   with z.open(member)as f:
    selected_fn=(lambda r:r['table']=='stocks'and r['ticker']in TARGET)if table=='tickers'else(lambda r:r['ticker']in TARGET and r['action']in RELEVANT)
    _,selected,meta=scan(f,str(p)+'!'+member.filename,selected_fn)
   assert meta['uncompressed_bytes']==member.file_size
  raw_witness[table]=selected;raw_meta[table]=meta|dict(zip=pin(p),receipt=pin(RAW/'evidence'/(table+'.json')),zip_member_crc_verified_by_complete_read=True)
 master={r['ticker']:r for r in tables['security_master_native.csv']};life={r['ticker']:r for r in tables['listing_life_boundaries.csv']};assert len(master)==21052 and len({r['permaticker']for r in master.values()})==21052
 units={s for lr in life.values()for s in lr['prior_unit_tickers'].split(';')if s};unit_perms={int(master[s]['permaticker'])for s in units if s in master}
 exchanges=defaultdict(list);sics=defaultdict(list)
 for row in tables['exchange_intervals_vendor_reconstruction.csv']:exchanges[row['ticker']].append(row)
 for row in tables['sic_intervals_vendor_reconstruction.csv']:sics[row['ticker']].append(row)
 for group in [exchanges,sics]:
  for values in group.values():values.sort(key=lambda r:r['start_date'])
 venue_issues=doc(DER/'exchange_chain_issues.json');sic_issues=doc(DER/'sic_chain_issues.json');ctx=SimpleNamespace(life=life,exchanges=exchanges,sics=sics,venue_bad={r['ticker']for r in venue_issues},sic_bad={r['ticker']for r in sic_issues},unit_perms=unit_perms)
 handoff=doc(PIPE/'history2_full_period_batch_v1/FIRST_WAVE_HANDOFF.json');predicate=checked(handoff['d65_future_prepared_inputs']['predicate']);checked(handoff['d65_future_prepared_inputs']['engine']);s=importlib.util.spec_from_file_location('_binary_proof_frozen_predicate',predicate);rule=importlib.util.module_from_spec(s);s.loader.exec_module(rule)
 ready=doc(QUAL/'READY.json');axis_ref=ready['axis']|dict(path=str(QUAL/'axis.npz'));checked(axis_ref)
 with np.load(QUAL/'axis.npz',allow_pickle=False)as x:natives=x['native'].tolist();master_lines=x['master_line'].tolist()
 assert len(natives)==len(set(natives))==21052
 index={t:natives.index(n)for t,n in TARGET.items()};states={};qual_pins=[pin(QUAL/'READY.json'),axis_ref];part_refs={}
 for month in sorted(doc(PIPE/'history2_full_period_batch_v1/MONTH_NODE_PLAN.json')['months']):
  descriptor=ready['nodes']['DELAYED:'+month];part=descriptor['part'];part_refs.setdefault(part,[]).append((month,descriptor))
 for part,nodes in part_refs.items():
  commit=doc(QUAL/part/'COMMIT.json');rp=QUAL/part/'raster.npz';checked(commit['raster']|dict(path=str(rp)));qual_pins +=[pin(QUAL/part/'COMMIT.json'),pin(rp)];reverse={v:k for k,v in commit['reason_codes'].items()}
  with np.load(rp,allow_pickle=False)as x:
   keys=x['keys'].tolist();st=x['state'];reasons=x['reason']
   for month,d in nodes:
    row=d['index'];assert keys[row]=='DELAYED:'+month and commit['keys'][row]==keys[row]
    for ticker,i in index.items():states[(ticker,month)]=dict(state=int(st[row,i]),reason=reverse[int(reasons[row,i])],part=part,array_row=row,native_column=i,node=d['node'])
 del st,reasons
 target_months={r['ticker']:r['affected_months']for r in audit['rows']if r['ticker']in TARGET};assert sum(map(len,target_months.values()))==730
 records=[];impact=[];counterexamples=[];pair_source=tables['paired_historical_events.csv'];source_master={r['row']['ticker']:r for r in raw_witness['tickers']};assert set(source_master)==set(TARGET)
 for ticker,native in TARGET.items():
  m=master[ticker];lr=life[ticker];raw=source_master[ticker];assert int(m['permaticker'])==int(raw['row']['permaticker'])==native and m['security_id']=='SHARADAR:'+str(native)
  assert all(m[k]==v for k,v in raw['row'].items());mw=next(x for x in witnesses['security_master_native.csv']if x['row']['ticker']==ticker);assert master_lines[index[ticker]]==mw['physical_line_start']
  actions=[w for w in raw_witness['actions']if w['row']['ticker']==ticker];group=defaultdict(lambda:defaultdict(list))
  for w in actions:
   r=w['row'];group[r['date']][r['action']].append(w)
  expectedpairs=[]
  for day,ps in sorted(group.items()):
   for family,left,right,field in [('exchange','exchangefrom','exchangeto','contraname'),('sicchange','sicchangefrom','sicchangeto','value')]:
    if left not in ps and right not in ps:continue
    assert len(ps[left])==len(ps[right])==1;leftrow=ps[left][0]['row'];rightrow=ps[right][0]['row'];p=next(x for x in pair_source if x['ticker']==ticker and x['date']==day and x['event_family']==family);assert p['pair_valid']=='True'and p['from_value']==leftrow[field]and p['to_value']==rightrow[field]and p['from_count']==p['to_count']=='1';expectedpairs.append(dict(derived_pair=p,raw_from=ps[left][0],raw_to=ps[right][0]))
  actualpairs=[x for x in pair_source if x['ticker']==ticker and x['event_family']in ['exchange','sicchange']];assert len(expectedpairs)==len(actualpairs)
  for action,col in [('listed','listed_dates'),('initiated','initiated_dates'),('delisted','last_trade_exit_dates'),('spacunitseparation','common_unit_separation_dates')]:assert sorted({w['row']['date']for w in actions if w['row']['action']==action})==([v for v in lr[col].split(';')if v])
  positive=[v for col in ['listed_dates','initiated_dates']for v in lr[col].split(';')if v];assert positive;start=min(positive);ends=[v for v in lr['last_trade_exit_dates'].split(';')if v];assert len(ends)<=1;end=ends[0]if ends else None
  kind='VENUE_NOT_NASDAQ'if ticker=='KEGX'else'SIC_NOT_6798_PROXY';family='exchange'if ticker=='KEGX'else'sicchange';field='exchange'if ticker=='KEGX'else'sic_code';values={p[side]for p in actualpairs if p['event_family']==family for side in ['from_value','to_value']};values.update(x[field]for x in(exchanges[ticker]if ticker=='KEGX'else sics[ticker]));values.add(m['exchange']if ticker=='KEGX'else m['siccode']);issues=[x for x in(venue_issues if ticker=='KEGX'else sic_issues)if x['ticker']==ticker];assert len(issues)==1
  for issue in issues:values.update(issue[k]for k in ['expected_from','actual_from']if k in issue);values.update(issue[k]for k in ['expected','actual']if k in issue)
  certificate=predicate_certificate(sorted(values),'NASDAQ'if ticker=='KEGX'else'6798',(lambda x:x)if ticker=='KEGX'else code);assert certificate['constant_false_proven']
  months=[];hypoctx=SimpleNamespace(**(vars(ctx)|dict(venue_bad=ctx.venue_bad-{ticker}if ticker=='KEGX'else ctx.venue_bad,sic_bad=ctx.sic_bad-{ticker}if ticker!='KEGX'else ctx.sic_bad)))
  for month in sorted(d[1]for d in states if d[0]==ticker):
   old=states[(ticker,month)];day=old['node']['date_key'];current=rule.classify_v2(m,ctx,day);assert current['reason']==old['reason']and old['state']==(2 if current['uncertain']else 1 if current['eligible']else 0)
   affected=month in target_months[ticker]
   if affected:assert old['state']==2 and old['reason']==('UNKNOWN_EXCHANGE_CHAIN_CONFLICT'if ticker=='KEGX'else'UNKNOWN_HISTORICAL_SIC_REIT_SCREEN')and day>=start and(not end or day<=end)
   projected=rule.classify_v2(m,hypoctx,day);months.append(dict(month=month,**old,current_rule_reason_confirmed=True,in_affected_existing_unknown_set=affected,counterfactual_only_not_adopted=dict(reason=projected['reason'],eligible=projected['eligible'],unknown=projected['uncertain'])))
  assert [x['month']for x in months if x['in_affected_existing_unknown_set']]==target_months[ticker]
  if ticker!='KEGX':
   assert all(x['counterfactual_only_not_adopted']['eligible']for x in months if x['in_affected_existing_unknown_set'])
   if code(sics[ticker][-1]['sic_code'])!=code(m['siccode']):counterexamples.append(dict(kind='ACTUAL_CURRENT_MASTER_VS_RECONSTRUCTED_TAIL_DISAGREE_EXACT_SIC_NOT_RESOLVED',ticker=ticker,native=native,master_sic=m['siccode'],reconstructed_tail=sics[ticker][-1],same_binary_proxy_only=True))
  else:assert all(x['counterfactual_only_not_adopted']['reason']=='NOT_NASDAQ_AT_MONTH_END'for x in months if x['in_affected_existing_unknown_set'])
  last_needed=max(x['node']['date_key']for x in months);left=max('2010-01-01',start);right=min((date.fromisoformat(last_needed)+timedelta(days=1)).isoformat(),(date.fromisoformat(end)+timedelta(days=1)).isoformat())if end else(date.fromisoformat(last_needed)+timedelta(days=1)).isoformat();breaks={left,right}
  for row in exchanges[ticker]+sics[ticker]:
   a0,z0=interval(row,'venue'if 'exchange'in row else'sic')
   if left<a0<right:breaks.add(a0)
   if z0 and left<z0<right:breaks.add(z0)
  cuts=sorted(breaks);segments=[]
  for a0,z0 in zip(cuts,cuts[1:]):
   venue=rule.state(exchanges[ticker],a0,'end_date_inclusive');sic=rule.state(sics[ticker],a0,'end_date_exclusive');assert venue and sic;segments.append(dict(start_inclusive=a0,end_exclusive=z0,source_venue=venue,source_sic=sic,binary_predicate=False,exact_chain_resolved=False))
  records.append(dict(native=native,ticker=ticker,kind=kind,master_source=raw,derived_master=mw,life=lr,life_start=start,last_trade_inclusive=end,vendor_identity_mapping_only=True,raw_paired_reconstruction_verified=expectedpairs,original_chain_issues=issues,certificate=certificate,segments=segments,months=months,existing_affected_months=len(target_months[ticker]),conditional_mathematical_invariance=True,requires_new_root_adopted_isolation_policy=True,exact_chain_resolved=False,legal_reit_status_proven=False))
  impact.append(dict(native=native,ticker=ticker,existing_unknown_months=len(target_months[ticker]),current_state_unchanged=True,counterfactual_only='EXCLUDED_NOT_NASDAQ'if ticker=='KEGX'else'ELIGIBLE_AFTER_SIC_PROXY_GATE_ONLY_UNDER_NEW_ADOPTION'))
 # Local countermodels delimit the theorem; no actual legal REIT status is inferred.
 assert not predicate_certificate(['OTC','NASDAQ'],'NASDAQ')['constant_false_proven'];assert not predicate_certificate(['3674',None],'6798',code)['constant_false_proven'];assert not predicate_certificate(['3674','6798.0'],'6798',code)['constant_false_proven']
 counterexamples +=[dict(kind='EXPLICIT_SYNTHETIC_COUNTERMODEL',case='unseen NASDAQ or SIC6798 candidate defeats invariance; event-completeness remains an adopted assumption, not newly proved'),dict(kind='EXPLICIT_LOGICAL_COUNTERMODEL',case='legal_REIT=True with SIC6799 satisfies a non6798 proxy; legal status is unconstrained and not cleared'),dict(kind='ACTUAL_MISSING_SIC_NOT_A_NON6798_PROOF',entities=[dict(native=r['native'],ticker=r['ticker'],months=r['count'])for r in audit['rows']if r['kind']=='MISSING_SIC'],unchanged_unknown_security_months=310)]
 permonth=Counter(x['month']for r in records for x in r['months']if x['in_affected_existing_unknown_set']);remaining={m:n-permonth[m]for m,n in audit['all_192_month_unknown_counts'].items()};assert min(remaining.values())>0
 sources=[pin(DER/n)for n in csvmeta]+[pin(DER/n)for n in ['exchange_chain_issues.json','sic_chain_issues.json']]+[pin(predicate),pin(checked(handoff['d65_future_prepared_inputs']['engine']))]+qual_pins
 for r in sources:checked(r)
 for r in doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 save('PHYSICAL_SOURCE_WITNESSES.json',dict(csv_metadata=csvmeta,derived_rows=witnesses,raw_metadata=raw_meta,raw_rows=raw_witness,sources=sources))
 save('PROOFS.json',dict(status='CONDITIONAL_BINARY_INVARIANCE_PROVED_NOT_QUALIFICATION_ADOPTED',records=records,assumptions=['Original same-vendor-native mapping and event-history-completeness-within-coverage contract retained, not independently proved','Allowed ambiguity ranges over all observed raw pair, derived interval, chain-conflict and current master candidate values','Original conditional date-state policy; no strict historical announcement-known-at proof'],preserved=['Exact venue/SIC chain conflicts','Legal REIT status unproved','Other foreign, missing SIC and unit-role unknowns','All original qualification rasters, factor artifacts and official ledgers'],qualification_changed=False,formal_credit=0,factor_computation=False))
 save('COUNTEREXAMPLES_AND_IMPACT.json',dict(impact=impact,counterexamples=counterexamples,candidate_unknown_months=730,venue_candidate_months=131,sic_candidate_months=599,current_unknown_security_months=68304,current_unknown_unchanged=True,counterfactual_after_all9_adopted_unknown=67574,counterfactual_monthly_unknown=remaining,all192_months_still_have_unknown=True,not_full_DAY_HISTORY_census=True,source_node_policy='Use actual DELAYED node.date_key/asof/known_at, not score month calendar end or observation session',root_required_next='Adopt a new per-native binary-isolation sidecar policy, then versioned DAY/HISTORY/DELAYED qualification plus independent nonaffected/fullaxis/clock validation; downstream old raster hashes and HELD remain old versions',formal_credit=0))
 summary=dict(status='NINE_ENTITY_CONDITIONAL_BINARY_PROOF_COMPLETE_NOT_ADOPTED',natives=9,venue_months=131,sic_months=599,current_unknown_unchanged=68304,exact_chain_conflicts_resolved=0,qualification_changes=0,factor_calls=0,formal_credit=0);save('SUMMARY.json',summary);return summary
if __name__=='__main__':print(json.dumps(main()))
