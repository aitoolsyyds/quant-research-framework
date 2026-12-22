import json
import pandas as pd
from reader import NativeFinancialReader,P

def fixtures():
 master=pd.DataFrame([{'ticker':'X','security_id':'SHARADAR:1','currency':'USD'}]);sessions=pd.DataFrame({'session_date':['2021-02-01','2021-03-01','2021-04-01','2021-05-03'],'close_at':['2021-02-01T21:00:00Z','2021-03-01T21:00:00Z','2021-04-01T20:00:00Z','2021-05-03T20:00:00Z']})
 base={'ticker':'X','dimension':'ARQ','reportperiod':'2020-12-31','fiscalperiod':'2020-Q4','date':'2021-01-29','assets':'10','lastupdated':'2026-01-01'}
 def reader(rows,meta=master,notes=None):return NativeFinancialReader(source_frame=pd.DataFrame(rows),master=meta,sessions=sessions,notices=pd.DataFrame() if notes is None else notes,overlay={},index=pd.DataFrame())
 def request(id='x',clock='2021-03-02T21:00:00Z',**kw):return {'request_id':id,'security_id':'SHARADAR:1','dimension':'ARQ','decision_at':clock,'fields':['assets'],'history_count':1,**kw}
 checks=[]
 def test(name,ok,evidence):checks.append({'name':name,'pass':bool(ok),'evidence':evidence})
 conflict=[base,{**base,'date':'2021-02-26','assets':'20'},{**base,'date':'2021-02-26','assets':'21'}]
 out=reader(conflict).read([request(),request('early','2021-02-15T21:00:00Z')]);a,b=out['results'];test('public_latest_conflict_no_fallback',a['status']=='LOCAL_ISOLATED_HISTORY' and a['records'][0]['value'] is None and len(a['records'][0]['conflicting_source_refs'])==2,a);test('future_conflict_keeps_old10',b['status']=='READY_NATIVE_HISTORY' and b['records'][0]['value']=='10',b);test('request_keys_and_count_preserved',out['request_count']==out['result_count']==2 and [r['request_id']for r in out['results']]==['x','early'],out['result_count'])
 for raw in ['', 'bad', 'inf']:
  x=reader([base,{**base,'date':'2021-02-26','assets':raw}]).read([request()])['results'][0];test('latest_'+repr(raw)+'_no_old_value',x['status']=='LOCAL_ISOLATED_HISTORY' and x['records'][0]['value'] is None,x)
 x=reader([base,{**base,'date':'2021-02-26','assets':'20'}]).read([request()])['results'][0];test('latest_valid_and_older_trace',x['records'][0]['value']=='20' and len(x['source_selection_audit'])==1,x)
 x=reader([base]).read([request(clock='2021-02-01T20:59:59Z')])['results'][0];test('future_fact_not_usable_and_no_future_value_in_exclusion',x['reason']=='no_fact_available_at_decision' and x['excluded_sources'] and 'value'not in x['excluded_sources'][0],x)
 x=reader([base]).read([request(expected_reportperiod='2021-03-31')])['results'][0];test('expected_period_never_falls_back',x['reason']=='expected_reportperiod_not_available' and not x['records'],x)
 for dim,token in [('ARQ','2020-FY'),('ART','2020-FY'),('ARY','2020-Q4')]:
  x=reader([{**base,'dimension':dim,'fiscalperiod':token}]).read([request(dimension=dim)])['results'][0];test(dim+'_invalid_period_tag',x['status']=='LOCAL_ISOLATED_HISTORY' and x['records'][0]['value'] is None,x)
 x=reader([base]).read([request(dimension='MRY')])['results'][0];test('MR_request_rejected',x['reason']=='MR_or_unknown_dimension_not_historical_PIT',x)
 x=reader([base]).read([request(security_id='SHARADAR:999')])['results'][0];test('missing_native_metadata',x['reason']=='native_metadata_not_found',x)
 meta=pd.concat([master,pd.DataFrame([{'ticker':'X','security_id':'SHARADAR:2','currency':'USD'}])],ignore_index=True);x=reader([base],meta).read([request()])['results'][0];test('class_metadata_collision',x['reason']=='ticker_maps_multiple_native_classes',x)
 x=reader([base]).read([request(fields=['NI'])])['results'][0];test('author_helper_not_source_field',x['reason']=='unsupported_or_control_only_field_request',x)
 x=reader([base]).read([request(fields=['assets','date','dimension'])])['results'][0];test('controls_retained_as_metadata',x['status']=='READY_NATIVE_HISTORY' and x['records'][0]['filing_date']==base['date'] and x['records'][0]['dimension']=='ARQ',x)
 x=reader([base]).read([request(history_count=4)])['results'][0];test('insufficient_history_not_filled',x['history_status']=='wrong_number_of_fiscal_periods' and len(x['records'])==1,x)
 q=[{**base,'date':'2021-01-29','fiscalperiod':f,'reportperiod':d}for f,d in [('2020-Q1','2020-03-31'),('2020-Q3','2020-09-30'),('2020-Q4','2020-12-31')]];x=reader(q).read([request(history_count=3)])['results'][0];test('missing_quarter_detected',x['history_status']=='missing_fiscal_period',x)
 notes=pd.DataFrame([{'permaticker':'1','filing_date':'2021-02-26'}]);x=reader([base],notes=notes).read([request()])['results'][0];test('dependent_nonreliance_held',x['field_states']['assets']==['dependent_nonreliance_scope_review'],x)
 x=reader([base,{**base,'date':'2021-03-31','assets':'25'}],notes=notes).read([request(clock='2021-04-02T21:00:00Z')])['results'][0];test('new_fact_after_notice_not_permanent_ticker_ban',x['status']=='READY_NATIVE_HISTORY' and x['records'][0]['value']=='25',x)
 for key,value,reason in [('expected_ticker','OTHER','expected_native_ticker_mismatch'),('expected_currency','EUR','expected_snapshot_currency_mismatch')]:
  x=reader([base]).read([request(**{key:value})])['results'][0];test(key+'_mismatch_isolated',x['reason']==reason,x)
 x=reader([{**base,'assets':'0'}]).read([request()])['results'][0];test('zero_native_quantity_preserved',x['status']=='READY_NATIVE_HISTORY' and x['records'][0]['value']=='0',x)
 x=reader([base,{**base,'date':'2021-05-31','assets':'99'}]).read([request(clock='2021-06-01T21:00:00Z')])['results'][0];test('missing_calendar_cannot_expose_old_as_latest',x['reason']=='relevant_source_availability_unresolved' and not x['records'],x)
 result={'status':'PASS' if all(c['pass']for c in checks)else'ISSUES','count':len(checks),'checks':checks,'source':'ARTIFICIAL_FIXTURES_ONLY'};(P/'mechanism_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('fixtures',result['status'],len(checks));assert result['status']=='PASS'
if __name__=='__main__':fixtures()
