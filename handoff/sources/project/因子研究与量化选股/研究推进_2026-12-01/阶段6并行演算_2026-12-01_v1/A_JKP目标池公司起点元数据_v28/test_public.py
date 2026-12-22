import audit
from datetime import date
checks=[]
def test(name,condition):
 assert condition,name;checks.append(name)
test('vendor_left_boundary_censored',audit.origin_state('1997-12-31')=='LEFT_BOUNDARY_CENSORED')
test('later_origin_not_claim_IPO',audit.origin_state('2014-01-02')=='OBSERVED_VENDOR_ORIGIN_NOT_IPO')
test('missing_not_zero_or_fallback',audit.origin_state('')=='NO_SOURCE_ORIGIN')
test('future_origin_is_separate',audit.origin_state('2021-01-01')=='ORIGIN_AFTER_TARGET')
test('native_keeps_identifier_not_float',audit.native('SHARADAR:0012')=='0012')
e={'endpoint_state':'DISTINCT_CLASSES_SAME_CURRENT_CIK','date_raw':'2020-12-31'}
test('date_equal_included_candidate_only',audit.edge_state(e)=='DIRECT_BEFORE_DATE_CANDIDATE_NOT_VALIDITY_PROOF')
e['date_raw']='2021-01-01';test('future_not_retrofilled',audit.edge_state(e)=='POST_TARGET_RELATION_ONLY')
e['endpoint_state']='ENDPOINT_NOT_UNIQUE_IN_CURRENT_STOCKS_MASTER';test('unresolved_not_merged',audit.edge_state(e)=='UNRESOLVED_OR_CIK_UNVERIFIED')
try:audit.unique([{'id':'1'},{'id':'1'}],'id')
except AssertionError:checks.append('duplicate_native_rejected')
else:raise AssertionError('duplicate')
try:audit.origin_state('invalid')
except ValueError:checks.append('bad_date_rejected')
else:raise AssertionError('invaliddate')
audit.save('public_tests.json',dict(status='PASS',checks=checks,real_payload_reads=0));print(len(checks),'PASS')
