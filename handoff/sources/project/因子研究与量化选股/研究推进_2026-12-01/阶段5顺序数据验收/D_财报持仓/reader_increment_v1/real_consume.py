import json
from decimal import Decimal
import pyarrow as pa
import pyarrow.parquet as pq
from reader import NativeFinancialReader,P

def main():
 if (P/'actual_projection.parquet').exists() or (P/'actual_reader_output.json').exists():raise SystemExit('Existing actual query retained; do not replay. Read cached output for review.')
 def req(name,id,dim,clock,fields,n=1,end=None):return {'request_id':name,'security_id':id,'dimension':dim,'decision_at':clock,'fields':fields,'history_count':n,**({'expected_reportperiod':end}if end else{})}
 requests=[req('AAPL_annual','SHARADAR:199059','ARY','2020-01-02T22:00:00Z',['assets','gp','revenue','date']),req('AAPL_4quarters','SHARADAR:199059','ARQ','2020-01-02T22:00:00Z',['assets','ncfo'],4),req('AAPL_native_ART','SHARADAR:199059','ART','2020-01-02T22:00:00Z',['ncfo']),req('KHC_original','SHARADAR:165518','ARY','2018-03-01T22:00:00Z',['assets'],end='2017-12-30'),req('KHC_nonreliance','SHARADAR:165518','ARY','2019-05-07T22:00:00Z',['assets'],end='2017-12-30'),req('KHC_corrected','SHARADAR:165518','ARY','2019-06-10T22:00:00Z',['assets'],end='2017-12-30'),req('KHC_mixed_field_scope','SHARADAR:165518','ARY','2019-06-10T22:00:00Z',['assets','netinc'],end='2017-12-30'),req('GOOG_no_income_bridge','SHARADAR:119496','ARY','2020-01-02T22:00:00Z',['netinc']),req('GOOGL_direct_income','SHARADAR:195146','ARY','2020-01-02T22:00:00Z',['netinc']),req('AAPL_before_source_history','SHARADAR:199059','ARY','1980-01-02T22:00:00Z',['assets']),req('missing_metadata','SHARADAR:999999999','ARY','2020-01-02T22:00:00Z',['assets'])]
 (P/'actual_requests.json').write_text(json.dumps(requests,ensure_ascii=False,indent=2)+'\n')
 reader=NativeFinancialReader();plan=reader.query_plan(requests);(P/'actual_query_plan.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n')
 output=reader.read(requests,query_evidence_path=P/'actual_query_execution_plan.json');pq.write_table(pa.Table.from_pandas(reader.last_projection,preserve_index=False),P/'actual_projection.parquet');(P/'actual_reader_output.json').write_text(json.dumps(output,ensure_ascii=False,indent=2)+'\n')
 rows={r['request_id']:r for r in output['results']};checks=[]
 def add(name,ok,proof):checks.append({'name':name,'pass':bool(ok),'evidence':proof})
 for name in ['AAPL_annual','AAPL_4quarters','AAPL_native_ART','KHC_original','KHC_corrected','GOOGL_direct_income']:add(name+'_usable',rows[name]['status']=='READY_NATIVE_HISTORY',{'status':rows[name]['status'],'reason':rows[name]['reason'],'periods':rows[name].get('selected_reportperiods')})
 for name,value in [('KHC_original','120232000000'),('KHC_corrected','120092000000')]:add(name+'_primary_value',rows[name]['records'][0]['value']==value,rows[name]['records'][0])
 add('KHC_notice_not_usable',rows['KHC_nonreliance']['records'][0]['status']=='known_dependent_asset_nonreliance',rows['KHC_nonreliance']['field_states'])
 mixed=rows['KHC_mixed_field_scope']['field_states'];add('KHC_asset_overlay_not_NI_overlay',mixed=={'assets':['valid_native_fact'],'netinc':['dependent_nonreliance_scope_review']},mixed)
 add('GOOG_no_cross_class_income',rows['GOOG_no_income_bridge']['reason']=='no_direct_native_financial_source_no_bridge_applied',rows['GOOG_no_income_bridge'])
 add('before_history_no_future_values',rows['AAPL_before_source_history']['status']=='ISOLATED_REQUEST' and not rows['AAPL_before_source_history']['records'],rows['AAPL_before_source_history']['reason'])
 add('missing_metadata_no_silent_drop',rows['missing_metadata']['reason']=='native_metadata_not_found',rows['missing_metadata'])
 add('all_requests_preserved',output['request_count']==output['result_count']==len(requests),[r['request_id']for r in output['results']])
 # Direct independent Decimal checks against the projected source strings, not another kernel call.
 for name in ['AAPL_annual','GOOGL_direct_income','AAPL_4quarters']:
  for row in rows[name]['records']:
   ref=row['source_ref']['source_key'];source=reader.last_projection
   for key,val in ref.items():source=source.loc[source[key].eq(val)]
   ok=len(source)==1 and Decimal(str(source.iloc[0][row['field']]))==Decimal(row['value']);add(name+'_raw_'+row['field']+'_'+row['reportperiod'],ok,{'source_ref':row['source_ref'],'value':row['value']})
 result={'status':'PASS'if all(c['pass']for c in checks)else'ISSUES','count':len(checks),'checks':checks,'query_receipt':output['query_receipt'],'source_rows_cached_only_for_recheck':len(reader.last_projection),'no_factor_or_ratio':True};(P/'real_consumer_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':result['status'],'checks':len(checks),'query':output['query_receipt']},ensure_ascii=False));assert result['status']=='PASS'
if __name__=='__main__':main()
