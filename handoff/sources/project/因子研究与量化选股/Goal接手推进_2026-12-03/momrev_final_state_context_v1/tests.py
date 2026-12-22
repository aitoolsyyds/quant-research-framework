"""Artificial final-state priority, required metadata and no numeric truncation."""
from copy import deepcopy
import numpy as np
import context as CTX
from final_common import *
T='2010-02-01T21:00:01+00:00';ref=dict(path='ARTIFICIAL',bytes=0,sha256='ARTIFICIAL')
m={'2010-01':dict(node='DELAYED:201001',qualification_node=dict(known_at_model=T),raster=ref,index=0,unknown=5,state_counts={0:21046,1:1,2:5},unrelated_pool_future_diagnostic='2099-01-01T00:00:00+00:00')};axis={7:0};arr={'2010-01':np.array([1])};own=F.ownmask(7,'2010-01',T,m,axis,arr)
r=dict(native=7,month='2010-01',period='201001',component='value',source_id=SOURCE,source_version=SV,project_version=INPUT_PV,context_version='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2',origin='REAL',actual_available_at=None,actual_published_at=None,value=None,own_qualification=own,signal_available_at=T,latest_input_available_at=T,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,state_candidate='SOURCE_NULL',necessary_own_index_dependencies=[dict(lag=37)],witness_lag=37,endpoint_states=['UNKNOWN_CLOCK']*30+['KNOWN_DOMAIN_INVALID'],clock_validation='ARTIFICIAL_INHERITED_RAW_FACT',whole_reference_pool_used=False)
for unknown in [0,5]:
 assert CTX.production_state('SOURCE_NULL',unknown)==CTX.oracle.final_expected('SOURCE_NULL',unknown)==('SOURCE_NULL','OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID')
 assert CTX.production_state('HELD',unknown)==CTX.oracle.final_expected('HELD',unknown)==('HELD','OWN_REQUIRED_STRICT_INDEX_EVIDENCE_UNKNOWN')
for fn in [CTX.production_state,CTX.oracle.final_expected]:
 try:fn('PENDING_REFERENCE_AND_NUMERICAL_BRANCH',0)
 except RuntimeError:pass
 else:raise AssertionError('NUMERICAL_BRANCH_TRUNCATED')
 assert fn('PENDING_REFERENCE_AND_NUMERICAL_BRANCH',5)==('HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION')
out=CTX.canonical(r,'SOURCE_NULL','OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID',m,axis,arr,ref,{})
assert out['state']=='SOURCE_NULL'and out['project_version']==PV and out['input_project_version']==INPUT_PV and out['scope_version']==SCOPE_VERSION and out['actual_available_at']is None and out['latest_input_available_at']==T
assert 'full_reference_pool_evidence'not in out and not out['whole_reference_pool_used']and len(out['necessary_own_index_dependencies'])==1
pending=deepcopy(r);pending.update(state_candidate='PENDING_REFERENCE_AND_NUMERICAL_BRANCH',endpoint_states=['VALID']*31,necessary_own_index_dependencies=[dict(lag=i)for i in LAGS],witness_lag=None)
out=CTX.canonical(pending,'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION',m,axis,arr,ref,{})
assert out['full_reference_pool_evidence']['namespace_count']==21052 and out['full_reference_pool_evidence']['unknown']==5
for x in [0,2]:
 try:CTX.canonical(r,'SOURCE_NULL','OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID',m,axis,{'2010-01':np.array([x])},ref,{})
 except AssertionError:pass
 else:raise AssertionError('OWNMASK_NOT1_ACCEPTED')
CTX.production_state=lambda *args:('WRONG','WRONG')
assert CTX.oracle.final_expected('SOURCE_NULL',0)[0]=='SOURCE_NULL'
print('PASS independent state transitions, ownNULL before unrelated unknown, ownmask rejection, fullpool lineage and numerical branch refusal')

# Exercise real expected stream routing using artificial frozen source rows.
old_rows,old_canonical=CTX.rows,CTX.canonical
try:
 def frozen_rows(ref):
  assert ref['tag']=='FROZEN_EXPECTED','CANDIDATE_DECODED_AS_EXPECTED_ANSWER'
  yield dict(native=7,month='2010-01',state_candidate='SOURCE_NULL',kind='INDEPENDENT_FROZEN')
 CTX.rows=frozen_rows
 CTX.canonical=lambda r,state,*args:dict(state=state,kind=r['kind'])
 coll=dict(records=[dict(bucket=7,batch=0,keys=1,expected=dict(tag='FROZEN_EXPECTED'),candidate=dict(tag='FORBIDDEN_PRODUCTION'),inputs={})])
 stream=CTX.generated(coll,True,m,axis,arr,ref);first=next(stream);stream.close()
 assert first==dict(state='SOURCE_NULL',kind='INDEPENDENT_FROZEN')
finally:CTX.rows,CTX.canonical=old_rows,old_canonical
print('PASS actual expected-stream routing never decodes artificial candidate answers')
