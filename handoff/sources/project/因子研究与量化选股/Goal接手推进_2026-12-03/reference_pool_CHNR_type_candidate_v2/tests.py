"""Artificial rule/clock boundary cases, never factor acceptance."""
import copy,types,ast,json,tempfile
from pathlib import Path
from adapter import *
from check import oracle
from build import metadata,verify_commit

def main():
 ready,monthly,years,nodes=metadata();ctx=setup([monthly['DELAYED:201001']]);raw=checked(doc(HANDOFF)['d65_future_prepared_inputs']['predicate']).read_text();old={};new={};exec(compile(raw,'<original fixture predicate>','exec'),old);exec(compile(assemble(raw,ctx['evidence']),'<candidate fixture predicate>','exec'),new)
 base=dict(ticker='CHNR',permaticker='119247',category='ADR Common Stock',isdelisted='N',lastpricedate='2026-11-27',_source_line=3862)
 def fixture(r):
  sym=r['ticker'];return types.SimpleNamespace(life={sym:dict(listed_dates='2000-01-01',initiated_dates='',last_trade_exit_dates='',common_unit_separation_dates='')},exchanges={sym:[dict(start_date='1900-01-01',end_date_inclusive='',exchange='NASDAQ')]},sics={sym:[dict(start_date='1900-01-01',end_date_exclusive='',sic_code='1040')]},venue_bad=set(),sic_bad=set(),unit_perms=set())
 cases=[]
 def case(name,r=None,change=None,day='2010-01-29',want='ELIGIBLE_VENDOR_RECONSTRUCTION'):
  r=copy.deepcopy(r or base);c=fixture(r)
  if change:change(c,r)
  result=new['classify_v2'](r,c,day);expected=oracle(r,c,day,ctx['evidence']);assert result['reason']==want and(result['eligible'],result['uncertain'])==(expected[0]==1,expected[0]==2)and expected[1]==want,name;cases.append(name)
 actual=dict(path='/bound/original/raster.npz',bytes=4,sha256='ab')
 verify_commit(actual,dict(bytes=4,sha256='ab'));cases.append('original_pathless_commit_bound_to_pinned_path')
 for bad in [dict(bytes=5,sha256='ab'),dict(bytes=4,sha256='drift'),dict(path='/wrong/raster.npz',bytes=4,sha256='ab'),dict(bytes=4,sha256='ab',ignored=True)]:
  try:verify_commit(actual,bad)
  except AssertionError:cases.append('commit_schema_or_bytes_hash_path_drift_rejected')
  else:raise AssertionError('bad commit accepted')
 case('admitted_native_date')
 for day in ['2004-01-30','2026-01-02']:case('inclusive_'+day,day=day)
 for day in ['2004-01-29','2026-01-03','2030-01-01']:case('outside_'+day,day=day,want='UNKNOWN_FOREIGN_CERTIFICATE_TYPE')
 for field,value in [('permaticker','119248'),('ticker','OTHER'),('_source_line',3863)]:
  r=dict(base);r[field]=value;case('wrong_'+field,r=r,want='UNKNOWN_FOREIGN_CERTIFICATE_TYPE')
 case('venue_exclusion',change=lambda c,r:c.exchanges[r['ticker']][0].update(exchange='NYSE'),want='NOT_NASDAQ_AT_MONTH_END')
 case('venue_conflict',change=lambda c,r:c.venue_bad.add(r['ticker']),want='UNKNOWN_EXCHANGE_CHAIN_CONFLICT')
 case('life_before',change=lambda c,r:c.life[r['ticker']].update(listed_dates='2020-01-01'),want='BEFORE_SOURCE_LISTED_OR_INITIATED_ANCHOR')
 case('life_after',change=lambda c,r:c.life[r['ticker']].update(last_trade_exit_dates='2009-12-31'),want='AFTER_SOURCE_LAST_TRADE_EXIT')
 case('unit_excluded',change=lambda c,r:c.unit_perms.add(119247),want='EXCLUDED_EXPLICIT_UNIT_SECURITY')
 case('before_unit_separation',change=lambda c,r:c.life[r['ticker']].update(common_unit_separation_dates='2020-01-01'),want='UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION')
 case('sic6798',change=lambda c,r:c.sics[r['ticker']][0].update(sic_code='6798'),want='EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY')
 case('sic_missing',change=lambda c,r:c.sics[r['ticker']][0].update(sic_code=''),want='UNKNOWN_HISTORICAL_SIC_REIT_SCREEN')
 case('sic_conflict',change=lambda c,r:c.sic_bad.add(r['ticker']),want='UNKNOWN_HISTORICAL_SIC_REIT_SCREEN')
 case('preferred',change=lambda c,r:r.update(category='ADR Preferred Common Stock'),want='EXCLUDED_NONCOMMON_CATEGORY')
 r=copy.deepcopy(base);c=fixture(r);assert old['classify_v2'](r,c,'2010-01-29')['reason']=='UNKNOWN_FOREIGN_CERTIFICATE_TYPE';assert oracle(r,c,'2010-01-29',None)[1]=='UNKNOWN_FOREIGN_CERTIFICATE_TYPE';cases.append('no_evidence_original_unchanged')
 for bad in [{},dict(ctx['evidence'],native=119248),dict(ctx['evidence'],start='1990-01-01')]:
  try:assemble(raw,bad)
  except(AssertionError,KeyError):cases.append('bad_or_missing_admission_rejected')
  else:raise AssertionError('bad evidence accepted')
 with tempfile.TemporaryDirectory()as tmp:
  p=Path(tmp)/'fact';p.write_text('pinned');ref=pin(p);p.write_text('drift')
  try:checked(ref)
  except AssertionError:cases.append('source_drift_rejected')
  else:raise AssertionError('drift accepted')
 node=monthly['DELAYED:201001'];q=ctx['q'];provider=ctx['providers'][0]
 future='2000-01-01T00:00:00+00:00';actual=provider.for_node(node,consumer_asof=future);assert actual['reason']==ctx['clock'](node,future)=='HELD_FUTURE_QUALIFICATION_CLOCK';cases.append('original_full_provider_future_clock_held')
 missing=dict(node,known_at_model=None);p=q.Qualification(ctx['original'],origin='REAL',source_pins=provider.source_pins,trusted_nodes=[missing]);assert p.for_node(missing)['reason']==ctx['clock'](missing,None)=='HELD_UNKNOWN_QUALIFICATION_CLOCK';cases.append('original_full_provider_unknown_clock_held')
 bad=dict(node,known_at_model='2030-01-01T00:00:00+00:00')
 try:provider._validate_plan_node(bad)
 except ValueError:cases.append('forged_modeled_clock_rejected')
 else:raise AssertionError('bad clock')
 save(H/'TEST_RESULT.json',dict(status='PASS_ARTIFICIAL_RULE_CLOCK_AND_DRIFT_CASES',cases=cases,count=len(cases),source_truth_oracle_independent=True,full_original_clock_provider_used=True,factor_acceptance=False));print('PASS',len(cases),'artificial cases')
if __name__=='__main__':main()
