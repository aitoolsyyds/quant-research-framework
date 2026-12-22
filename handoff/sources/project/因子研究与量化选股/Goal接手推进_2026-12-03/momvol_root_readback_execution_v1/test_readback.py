import copy,unittest
import root_readback as R
class StateReadback(unittest.TestCase):
 def row(self,own='SOURCE_NULL'):
  stamp='2010-02-01T21:00:00+00:00';q={'state':1,'known_at':stamp};source=dict(native=64,month='2010-01',source_id=R.SOURCE,source_version=R.SV,project_version=R.OWN_PV,context_version=R.OWN_CV,origin='REAL',period='201001',component='value',value=None,state_candidate=own,reason='ADOPTED_PROJECT_OBSERVED_MONTH_UPPER_LT24'if own=='SOURCE_NULL'else'CURRENT_OBSERVED_ROW_REQUIRED_FOR_AGE_FILTER',raw_kind='float64',snapshot_id='a'*64,own_qualification=q,signal_available_at=stamp,latest_input_available_at=stamp,upper_proof={'upper':1},input_admission={'current_observed':True,'lower':1},reference_membership_changed=False,source_obs24_after_qcut=True,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,final_factor_certified=False,actual_available_at=None,actual_published_at=None)
  definition={'binding':{'project_version':'original_project','parameters':{},'variant_key':None}};ref={'path':'ARTIFICIAL','bytes':1,'sha256':'fixture'};mask=dict(node='node',raster='raster',index=1,state_counts={0:21049,1:1,2:2},unknown=2,qualification_node={'known_at_model':stamp});lineage={'line':1};state,reason=R.expected_route(own,2)
  row={k:v for k,v in source.items()if k!='state_candidate'};row.update(project_version=R.PV,context_version=R.CV,input_project_version=R.OWN_PV,input_context_version=R.OWN_CV,input_reason=source['reason'],input_state_candidate=own,state=state,reason=reason,source_definition=ref,definition_project_version='original_project',parameters={},variant_key=None,project_return_policy='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL',author_ret_null_policy='FILL0_IN_SOURCE_AUTHOR_ONLY',unit='MOMENTUM_DECILE_INDEX_1_TO10_WHEN_VOLUME_TERCILE3',state_source_lineage=lineage,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,factor_usable=False,full_factor_state_certified=False,full_structure_state_only=True,latest_required_at=stamp,clock_validation='INHERITED_ACCEPTED_OWN_CLOCKS_AND_RECHECKED_FULLMASK_MODEL_CLOCK_NOT_RAW_LEAF_REAUDIT')
  if state=='SOURCE_NULL':row.update(whole_reference_pool_used=False,state_proof='SUFFICIENT_ADOPTED_OWN_UPPER_LT24_NO_UNRELATED_POOL_OR_FIELD_REQUIRED')
  else:row.update(whole_reference_pool_used=True,state_proof='SUFFICIENT_CURRENT_FULLMASK_UNKNOWN_NOT_A_FULLPOOL_HISTORICAL_FIELD_AUDIT',full_reference_pool_evidence=dict(node='node',axis='axis',raster='raster',row_index=1,namespace_count=21052,state_counts={'0':21049,'1':1,'2':2},unknown=2,qualification_node=mask['qualification_node'],rank_node_labels=['MomVol_Q10_short','MomVol_Q3_meanvol6_min5']),required_field_dependency_plan=R.dependency_plan('2010-01'),required_reference_leaf_fields_evaluated=False)
  return [row,source,lineage,False,copy.deepcopy(source),mask,'axis',2,q,ref,definition]
 def test_sufficient_upper_null(self):self.assertEqual(R.final_row(*self.row()),'SOURCE_NULL')
 def test_own_held_preserved_not_assumed_zero(self):self.assertEqual(R.final_row(*self.row('HELD')),'HELD')
 def test_pending_and_unknown_stays_held(self):self.assertEqual(R.final_row(*self.row('PENDING_REFERENCE')),'HELD')
 def test_complete_pool_stops_without_numerical_branch(self):
  with self.assertRaisesRegex(ValueError,'REQUIRES_ORIGINAL_NUMERICAL'):R.expected_route('HELD',0)
 def test_upper24_cannot_sufficient_null(self):
  a=self.row();a[0]['upper_proof']['upper']=24;a[4]['upper_proof']['upper']=24
  with self.assertRaisesRegex(ValueError,'UPPER_LT24'):R.final_row(*a)
 def test_author_fill0_not_project_policy(self):
  a=self.row();a[0]['project_return_policy']='FILL0'
  with self.assertRaisesRegex(ValueError,'RETURN_POLICY'):R.final_row(*a)
 def test_no_partial_pool_or_missing_rank_label(self):
  a=self.row('HELD');a[0]['full_reference_pool_evidence']['rank_node_labels']=['MomVol_Q10_short']
  with self.assertRaisesRegex(ValueError,'FULL192_REFERENCE'):R.final_row(*a)
 def test_source_null_is_actual_none(self):
  a=self.row();a[0]['value']=0
  with self.assertRaises(ValueError):R.final_row(*a)
 def test_model_clock_not_future(self):
  a=self.row();a[8]={'state':1,'known_at':'2010-02-02T21:00:00+00:00'}
  with self.assertRaisesRegex(ValueError,'OWN_MASK_AND_CLOCK'):R.final_row(*a)
 def test_old12_existing_fields_only_versions_may_change(self):
  a=self.row();a[3]=True;a[4]=dict(a[1],project_version='OLD',context_version='OLD');self.assertEqual(R.final_row(*a),'SOURCE_NULL');a[4]['value']=0
  with self.assertRaisesRegex(ValueError,'REUSE12'):R.final_row(*a)
 def test_dependency_calendar_not_compressed(self):
  d=R.dependency_plan('2010-01');self.assertEqual(d['rank_nodes'][0]['fields']['price_index'],['2009-07','2009-08','2009-09','2009-10','2009-11','2009-12']);self.assertEqual(d['rank_nodes'][1]['fields']['monthly_volume'][-1],'2010-01')
if __name__=='__main__':unittest.main()
