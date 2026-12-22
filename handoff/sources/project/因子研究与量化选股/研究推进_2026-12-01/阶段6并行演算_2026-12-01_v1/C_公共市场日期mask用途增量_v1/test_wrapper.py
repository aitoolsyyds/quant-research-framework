from pathlib import Path
import datetime,json,hashlib,sys
from mask_wrapper import FF3DateValidity,MaskInputError,ROUTE,PURPOSE
H=Path(__file__).resolve().parent
contract=json.loads((H/'use_contract.json').read_text());before=contract['bindings']
bind=lambda p:dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
client=FF3DateValidity();tests=[];examples=[]
def lookup(dates,at='2021-01-04T21:00:00Z',**kw):
 return client.lookup(dates,at,purpose=kw.get('purpose',PURPOSE),route_id=kw.get('route_id',ROUTE),source_family=kw.get('source_family','FF3'))
def good(name,dates,at='2021-01-04T21:00:00Z'):
 r=lookup(dates,at);assert len(r['rows'])==len(dates)
 assert all(type(x['market_nonmissing']) is bool for x in r['rows'])
 assert not any(k in json.dumps(r) for k in ['Mkt-RF','rf_decimal','market_value'])
 examples.append(dict(name=name,result=r));tests.append(dict(name=name,status='PASS'))
 return r
def bad(name,fn):
 try:fn()
 except ValueError as e:tests.append(dict(name=name,status='PASS_REJECT',error_type=type(e).__name__,message=str(e)))
 else:raise AssertionError(name)
r=good('actual_two_months_complete',['2020-11-30','2020-12-30','2020-12-31'])
assert r['modeled_research_use_not_before']=='2021-01-04T21:00:00+00:00'
good('duplicates_preserved',['2020-12-31','2020-12-31'])
good('DST_next_month_session_uses_actual_close',['2020-02-28'],'2020-03-02T21:00:00Z')
good('post_DST_actual_close',['2020-03-31'],'2020-04-01T20:00:00Z')
bad('before_next_session_close',lambda:lookup(['2020-12-31'],'2021-01-04T20:59:59Z'))
bad('unfinished_dependency_month',lambda:lookup(['2020-12-30'],'2020-12-31T21:00:01Z'))
bad('missing_timezone',lambda:lookup(['2020-12-31'],'2021-01-04T21:00:00'))
bad('empty_dependency_list',lambda:lookup([]))
bad('holiday_not_observed_session',lambda:lookup(['2020-12-25']))
bad('outside_vintage',lambda:lookup(['2026-10-01'],'2026-11-02T21:00:00Z'))
bad('invalid_calendar_date',lambda:lookup(['2020-02-30']))
bad('Unicode_digits',lambda:lookup(['2020-12-٣١']))
bad('wrong_family',lambda:lookup(['2020-12-31'],source_family='FF5'))
bad('wrong_route',lambda:lookup(['2020-12-31'],route_id='JKP_SOURCE_MKTRF'))
for purpose in ['effect_study','live_trading','historical_known_input']:
 bad('wrong_purpose_'+purpose,lambda p=purpose:lookup(['2020-12-31'],purpose=p))
bad('outside_approved_calendar',lambda:lookup(['1997-01-02']))
# Clearly artificial interface mutations, never written into source/real masks.
actual=client.parsed
client.parsed={**actual,'rows':dict(actual['rows'])};client.parsed['rows'].pop('20201231')
bad('fixture_source_row_missing',lambda:lookup(['2020-12-31']))
client.parsed={**actual,'rows':dict(actual['rows'])}
row=dict(actual['rows']['20201231']);row['values']=dict(row['values']);row['values']['Mkt-RF']=None
client.parsed['rows']['20201231']=row
x=lookup(['2020-12-31']);assert x['rows'][0]['market_nonmissing'] is False
tests.append(dict(name='fixture_present_row_missing_market_returns_False_not_zero',status='PASS'))
client.parsed={**actual,'columns':['Mkt-RF','SMB','HML','RMW','CMA','RF'],'source_family':'FF5'}
bad('fixture_actual_family_mismatch',lambda:lookup(['2020-12-31']))
client.parsed=actual
assert all(bind(Path(b['path']))==b for b in before.values())
(H/'examples.json').write_text(json.dumps(dict(kind='Actual small public source calls only; no market numeric values',examples=examples),ensure_ascii=False,indent=2)+'\n')
(H/'test_result.json').write_text(json.dumps(dict(status='PASS_LOCAL_WRAPPER_ONLY_NOT_ACTIVATED_FOR_A',checks=len(tests),tests=tests,actual_public_calls=4,fixture_mutations=3,public_ZIP_body_parses=1,public_source_bytes=178326,paid_body_reads=0,RF_numeric_values_read_by_wrapper=0,factor_values=0,source_code_and_calendar_bindings_unchanged=True,python=sys.executable,finished_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()),ensure_ascii=False,indent=2)+'\n')
print(json.dumps(dict(status='PASS_LOCAL_WRAPPER',checks=len(tests),actual_examples=4,source_unchanged=True),ensure_ascii=False),flush=True)
