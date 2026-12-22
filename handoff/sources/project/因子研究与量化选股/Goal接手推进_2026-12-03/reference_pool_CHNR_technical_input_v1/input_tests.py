"""Original C89/schema/clock/NULL/locator fixtures before real frame reads."""
import copy
import pyarrow.compute as pc
from source_controls import *
from check_inputs import exact_column,source_mask_check

def main():
 ctx=setup();plans,apps=schedules(ctx);a=apps[:3];days=[date.fromisoformat(x['observation_session'])for x in a];at=[datetime.fromisoformat(x['quote_ready_at'])for x in a];cols={}
 values=dict(native_security_id=[NATIVE]*3,ticker=['CHNR']*3,date=days,source_row_id=[0,1,2],original_row_group=[0]*3,original_row_offset=[0,1,2],source_namespace_id=[1]*3,carrier_row_group=[0]*3,carrier_row_offset=[0,1,2],carrier_physical_ordinal=[0,1,2],field_issue_mask=[0]*3,source_lastupdated_date=days,assumed_available_at=at,published_at=[None]*3,available_at=[None]*3,ordinary_observation_ready=[None]*3)
 for f in ['open','high','low','close','closeadj','closeunadj','volume']:values[f]=[0.,1.,2.]if f=='volume'else[1.]*3;values[f+'_purpose_quality_ready']=[True]*3;values[f+'_domain_ready']=[True]*3
 for f in ctx['schema']:cols[f.name]=pa.array(values[f.name],type=f.type)
 table=pa.Table.from_arrays([cols[f.name]for f in ctx['schema']],schema=ctx['schema']);record=dict(rows=3,hash=ctx['qa'].frame_digest(table),day_start=str(days[0]),day_end=str(days[-1]));ranges=(np.array([0]),np.array([3]));carrier=dict(row_group=0,start=0,rows=3)
 def qa(t):return ctx['qa'].compare_frame(t,15,record,NATIVE,{NATIVE},ranges,carrier,ctx['sessions'],ctx['closes'])
 qa(table);cases=['original_C89_positive_frame']
 for field,array in [('source_namespace_id',pa.array([2]*3,pa.uint8())),('source_row_id',pa.array([4,5,6],pa.int64())),('open_purpose_quality_ready',pa.array([False]*3)),('assumed_available_at',pa.array([None]*3,type=pa.timestamp('ns',tz='UTC')))]:
  bad=table.set_column(table.schema.get_field_index(field),field,array)
  try:qa(bad)
  except ValueError:cases.append(field+'_rejected')
  else:raise AssertionError('bad frame')
 for left,right in [(pa.array([0.],pa.float64()),pa.array([-0.],pa.float64())),(pa.array([None],pa.float64()),pa.array([0.],pa.float64()))]:
  try:exact_column(pa.chunked_array([left]),pa.chunked_array([right]))
  except AssertionError:cases.append('IEEE_or_NULL_change_rejected')
  else:raise AssertionError('lost bits')
 exact_column(pa.chunked_array([pa.array([None,-0.,1.],pa.float64())]),pa.chunked_array([pa.array([None,-0.,1.],pa.float64())]));cases.append('NULL_and_signed_zero_retained')
 rows=[dict(date=d,assumed_available_at=t,source_row_id=i)for i,(d,t)in enumerate(zip(days,at))];windows=list(window_rows(rows,a));assert [w['prefix_end_exclusive']for w in windows]==[1,2,3];cases.append('future_rows_excluded_from_prefix')
 wrong=copy.deepcopy(rows);wrong[0]['assumed_available_at']=None
 try:list(window_rows(wrong,a))
 except AssertionError:cases.append('missing_modeled_clock_not_filled')
 else:raise AssertionError('missing clock')
 save(H/'TEST_RESULT.json',dict(status='PASS_ORIGINAL_FRAME_AND_RAW_BITS_WINDOW_FIXTURES',cases=cases,count=len(cases),real_quote_values_decoded=False,generic_data_loader_selftests='Separate template selftests passed;approximate lag/fill rules not adopted'));print('PASS',len(cases),'originalQA/rawbits/clock/window fixtures')
if __name__=='__main__':main()
