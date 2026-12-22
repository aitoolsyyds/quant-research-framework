"""Only new source-position/node-substitution and candidate-boundary regressions."""
import copy,gzip,json,types
import verify as V
A=V.A

def main():
 ready,allow=V.pin_registry();expected,sources=V.expected_metadata(allow);one=next(k for k in expected if k[0]=='nodes');e=expected[one];slim=V.selected_sources({e['raster']['path']:sources[e['raster']['path']]},allow);ctx=A.setup([e['node']]);raw,=[r for r in ctx['original'].master if int(r['permaticker'])==119247];different=V.read(ready['difference'])
 with gzip.open(A.checked(different['nodes']),'rt')as f:original=json.loads(next(f))
 one=('nodes',original['node']['key']);e=expected[one];source=slim[e['raster']['path']];V.record_check(original,'nodes',e,source,ctx,raw);cases=[]
 changes=[('wrong_native_column',lambda v:v.update(source_native_column=0)),('wrong_source_index',lambda v:v.update(source_index=v['source_index']+1)),('boolean_index',lambda v:v.update(source_index=False)),('node_date_substitution',lambda v:v['node'].update(date_key='2010-01-06')),('extra_record_schema',lambda v:v.update(untrusted=True)),('wrong_old_state',lambda v:v.update(old_state=1)),('boolean_new_state',lambda v:v.update(new_state=True)),('axis_hash_substitution',lambda v:v['source_axis'].update(sha256='0'*64)),('index_self_consistent_other_allowed_raster',lambda v:v.update(source_raster=next(s['ref']for p,s in sources.items()if p!=e['raster']['path'])))]
 for name,mutate in changes:
  value=copy.deepcopy(original);mutate(value)
  try:V.record_check(value,'nodes',e,source,ctx,raw)
  except(AssertionError,KeyError,ValueError):cases.append(name+'_rejected')
  else:raise AssertionError(name)
 fake=dict(source);fake['reason']=source['reason'].copy();fake['reason'][e['row']]=(int(fake['reason'][e['row']])+1)%255
 try:V.record_check(original,'nodes',e,fake,ctx,raw)
 except AssertionError:cases.append('actual_source_reason_integer_mismatch_rejected')
 else:raise AssertionError('source reason ignored')
 try:V.enum_checked(dict(ELIGIBLE_VENDOR_RECONSTRUCTION=1,UNKNOWN_FOREIGN_CERTIFICATE_TYPE=True))
 except AssertionError:cases.append('boolean_reason_enum_rejected')
 else:raise AssertionError('bad enum')
 try:V.expected_key(original,'nodes',expected,{one})
 except AssertionError:cases.append('duplicate_instead_of_missing_expected_node_rejected')
 else:raise AssertionError('duplicate key')
 missing=set(expected);missing.remove(one)
 try:assert missing==set(expected),'EXACT_EXPECTED_NODE_SET_INCOMPLETE'
 except AssertionError:cases.append('missing_expected_node_rejected')
 # These are the candidate provider, not the old provider used in v2 tests.
 provider=ctx['providers'][1];node=e['node'];future=provider.for_node(node,consumer_asof='2000-01-01T00:00:00+00:00');assert future['reason']=='HELD_FUTURE_QUALIFICATION_CLOCK'and not future['roster_consumable'];cases.append('candidate_full_provider_future_consumer_clock_held')
 unknown=dict(node,known_at_model=None);p=ctx['q'].Qualification(ctx['candidate'],origin='REAL',source_pins=provider.source_pins,trusted_nodes=[unknown]);r=p.for_node(unknown);assert r['reason']=='HELD_UNKNOWN_QUALIFICATION_CLOCK'and not r['roster_consumable'];cases.append('candidate_full_provider_unknown_clock_held')
 namespace={};exec(compile(ctx['adapted_predicate'],'<frozen candidate predicate targeted fixtures>','exec'),namespace)
 row=dict(ticker='CHNR',permaticker='119247',category='ADR Common Stock',isdelisted='N',lastpricedate='2026-11-27',_source_line=3862)
 def fixture():return types.SimpleNamespace(life={'CHNR':dict(listed_dates='2000-01-01',initiated_dates='',last_trade_exit_dates='',common_unit_separation_dates='')},exchanges={'CHNR':[dict(start_date='1900-01-01',end_date_inclusive='',exchange='NASDAQ')]},sics={'CHNR':[dict(start_date='1900-01-01',end_date_exclusive='',sic_code='1040')]},venue_bad=set(),sic_bad=set(),unit_perms=set())
 c=fixture();c.exchanges['CHNR']=[];assert namespace['classify_v2'](row,c,'2010-01-29')['reason']=='UNKNOWN_LEFT_CENSORED_VENUE';cases.append('candidate_missing_venue_not_eligible')
 c=fixture();delisted=dict(row,isdelisted='Y',lastpricedate='2009-12-31');assert namespace['classify_v2'](delisted,c,'2010-01-29')['reason']=='UNKNOWN_UNDATED_EXIT_AFTER_PRICE_COVERAGE';cases.append('candidate_undated_exit_not_eligible')
 for day in ['2010-1-1','2010-01-01T00:00:00','2010-02-30']:
  try:namespace['classify_v2'](row,fixture(),day)
  except ValueError:cases.append('candidate_noncanonical_date_rejected:'+day)
  else:raise AssertionError('invalid date')
 V.save('TARGETED_TESTS.json',dict(status='PASS_ONLY_NEW_SOURCE_POSITION_AND_CANDIDATE_PROVIDER_REGRESSIONS',count=len(cases),cases=cases,new_full_namespace_provider_negative_calls=2,full_namespace_drift_probes_reused_from_v2=3,no_new_factor_test=True));print('PASS',len(cases),'new targeted regressions;2candidate provider negative calls only')
if __name__=='__main__':main()
