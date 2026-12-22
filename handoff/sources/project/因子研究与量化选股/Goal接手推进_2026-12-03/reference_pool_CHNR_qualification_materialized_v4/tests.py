"""Small actual-shape array and composite-binding negative cases only."""
import copy
from common import *
import check_materialized as actual_checker
from check_materialized import compare,check_binding,check_clock

def main():
 assert Path(actual_checker.__file__).resolve()==H/'check_materialized.py' and actual_checker.H==H,'WRONG_CHECKER_MODULE_ORIGIN'
 ctx=inputs();guide=guidance();assert guide['observed_dates_covered']==4024;col=3860;old=dict(state=np.full((2,21052),2,dtype='uint8'),reason=np.full((2,21052),4,dtype='uint8'),life_line=np.arange(42104,dtype='int32').reshape(2,21052),keys=np.array(['ONE','TWO']));patch=dict(source_index=0,source_native_column=col,old_state_code=2,new_state_code=1,old_reason_code=4,new_reason_code=3);new=apply_arrays(old,[patch],col);assert compare(old,new,[patch],col)==dict(state=1,reason=1);cases=['exact_shape_single_column_patch']
 for key,row,column in [('state',1,0),('reason',0,col+1),('life_line',1,12)]:
  bad={k:v.copy()for k,v in new.items()};bad[key][row,column]+=1
  try:compare(old,bad,[patch],col)
  except AssertionError:cases.append('unaffected_'+key+'_drift_rejected')
  else:raise AssertionError('drift')
 for patches in [[patch,patch],[dict(patch,source_native_column=0)],[dict(patch,source_index=2)],[dict(patch,old_reason_code=3)]]:
  try:apply_arrays(old,patches,col)
  except AssertionError:cases.append('duplicate_position_or_old_code_rejected')
  else:raise AssertionError('bad patch')
 payload=binding_payload(ctx);binding=dict(payload=payload,source_fingerprint=digest(payload));check_binding(binding,ctx);cases.append('composite_original_type_adapter_materializer_binding')
 for change in ['missing_adapter','old_fingerprint','wrong_type_adoption']:
  bad=copy.deepcopy(binding)
  if change=='missing_adapter':bad['payload'].pop('type_adapter');bad['source_fingerprint']=digest(bad['payload'])
  elif change=='old_fingerprint':bad['source_fingerprint']=payload['original_rules']['engine']['sha256']
  else:bad['payload']['accepted_type_evidence']['sha256']='0'*64;bad['source_fingerprint']=digest(bad['payload'])
  try:check_binding(bad,ctx)
  except AssertionError:cases.append(change+'_rejected')
  else:raise AssertionError('bad binding')
 node=next(iter(ctx['expected'].values()))['node'];check_clock(node)
 for value in [None,'2030-01-01T00:00:00+00:00']:
  bad=dict(node,known_at_model=value)
  try:check_clock(bad)
  except AssertionError:cases.append('unknown_or_future_materialized_clock_rejected')
  else:raise AssertionError('bad clock')
 cases.append('own_checker_absolute_origin_and_early_guidance_schema')
 dc=doc(G/'reference_pool_CHNR_input_reuse_census_v1/DAILY_IDENTITY_CENSUS.json');ic=doc(G/'reference_pool_CHNR_input_reuse_census_v1/D74_NATIVE_INDEX_CENSUS.json')
 for bad in [0,None,[1]]:
  wrong=copy.deepcopy(dc);wrong['missing_planned_dates']=bad
  try:guidance_record(wrong,ic)
  except AssertionError:cases.append('invalid_missing_dates_schema_or_nonempty_rejected')
  else:raise AssertionError('guidance schema accepted')
 save(H/'TEST_RESULT.json',dict(status='PASS_MATERIALIZATION_BOUNDARY_AND_BINDING_FIXTURES',count=len(cases),cases=cases,real_factor_or_quote_values=False));print('PASS',len(cases),'array/binding/clock regressions')
if __name__=='__main__':main()
