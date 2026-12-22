from dependencies import required,producer_state
from oracle import expected_route
from audit import probe
import json
r=probe();assert required('2010-01')['rank_nodes'][0]['fields']['price_index']==['2009-07','2009-08','2009-09','2009-10','2009-11','2009-12'];assert required('2010-01')['rank_nodes'][1]['fields']['monthly_volume']==['2009-08','2009-09','2009-10','2009-11','2009-12','2010-01']
for own in ['SOURCE_NULL','HELD','PENDING_REFERENCE']:
 for n in [0,1,21052]:assert producer_state(own,n)==expected_route(own,n)
assert producer_state('SOURCE_NULL',21052)[0]=='SOURCE_NULL';assert producer_state('HELD',0)[0]==producer_state('PENDING_REFERENCE',0)[0]=='REQUIRES_ORIGINAL_NUMERICAL_BRANCH'
print(json.dumps(dict(status='MOMVOL_DEFINITION_COORDINATES_STATE_ROUTE_INDEPENDENT_TRUTH_FIXTURES_PASSED',real_own_gate_calls=0,real_numeric_branch_calls=0,effects=False)))
# Canonical state proof must mark historical leaves not evaluated and cannot serialize numericroute.
import context as context
row=dict(native=123,month='2010-01',source_id='OSAP:2026.10:MomVol',source_version='9f053398c4995651d822e90d81526d0644c6f3e5',origin='REAL',value=None,actual_available_at=None,actual_published_at=None,reference_membership_changed=False,source_obs24_after_qcut=True,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,own_qualification={'state':1,'known_at':'2010-02-01T21:00:00+00:00'},state_candidate='PENDING_REFERENCE',reason='OWN_PROJECT_OBS24_LOWER_PASSED_NO_QCUT_OR_FACTOR',project_version='INPUT_PV',context_version='INPUT_CV')
mask=dict(unknown=1,node='DELAYED:201001',raster={'sha256':'r'},index=0,state_counts={0:0,1:21051,2:1},qualification_node={'known_at_model':'2010-02-01T21:00:00+00:00'})
q={'known_at':row['own_qualification']['known_at']};out=context.canonical(row,producer_state('PENDING_REFERENCE',1),mask,q,{},{});assert out['required_reference_leaf_fields_evaluated']is False and len(out['required_field_dependency_plan']['rank_nodes'])==2
try:context.canonical(row,producer_state('PENDING_REFERENCE',0),mask,q,{}, {})
except RuntimeError:pass
else:raise AssertionError('NUMERIC_ROUTE_CANNOT_BE_FINAL_HELD')
