"""Synthetic schemas and original in-memory transaction only; no real acceptance."""
from copy import deepcopy
from types import FunctionType
import json
import collect as c
import post as p

def main():
 for cases in [0,7,52,64]:c.validate_counts(dict(structure=dict(mode='full',checked=632,expected=632,differences=0),numeric=dict(mode='prespecified_sample',checked=cases,expected=cases,differences=0)),632,cases)
 rejected=0
 for counts in [dict(structure=dict(mode='full',checked=631,expected=632,differences=0),numeric=dict(mode='prespecified_sample',checked=7,expected=7,differences=0)),dict(structure=dict(mode='full',checked=632,expected=632,differences=0),numeric=dict(mode='prespecified_sample',checked=52,expected=52,differences=0)),dict(structure=dict(mode='full',checked=632,expected=632,differences=1),numeric=dict(mode='prespecified_sample',checked=7,expected=7,differences=0))]:
  try:c.validate_counts(counts,632,7)
  except ValueError:rejected+=1
  else:raise AssertionError('wrong full/dynamic sample schema accepted')
 record=dict(scope_id='tech265.44.2012',year='2012',bucket=44,keys=632,natives=1,prespecified_cases=7,finite_arithmetic_cases=3,states={'FINITE':500,'SOURCE_NULL':100,'HELD':32},full_scope_partition_sha256='ARTIFICIAL',evidence={'ARTIFICIAL':'ONLY_FIXTURE'})
 def only_fixture(r):c.need(r==record,'ONLY_EXACT_ARTIFICIAL_RECORD')
 change=FunctionType(p.changes.__code__,p.changes.__globals__|{'verify_record':only_fixture})
 calibration=dict(accepted_keys=162108,scope='ARTIFICIAL_old_six_date_reference_only')
 before=dict(raw={p.L.INDEX:b'ARTIFICIAL_FISCAL_INDEX',p.L.EVENTS:b'{}\n',p.L.PROGRESS:p.L.wire({'PRICE265_six_date_calibration_current':calibration})})
 added,after=change(None,deepcopy(before),[record]);assert added==[record['scope_id']];assert after[p.L.INDEX]==before['raw'][p.L.INDEX]
 metric=json.loads(after[p.L.PROGRESS])[p.AXIS];assert metric['accepted_keys']==632 and metric['planned_keys']==3243359220 and metric['planned_bucket_years']==1024 and metric['accepted_bucket_years']==1 and metric['prespecified_independent_cases']==7
 assert json.loads(after[p.L.PROGRESS])['PRICE265_six_date_calibration_current']==calibration
 assert change(None,{'raw':after},[record])==([],{})
 try:change(None,deepcopy(before),[record,record])
 except ValueError:pass
 else:raise AssertionError('Duplicate accepted')
 corrupt=deepcopy(after);progress=json.loads(corrupt[p.L.PROGRESS]);progress[p.AXIS]['accepted_scopes'][record['scope_id']]['keys']+=1;corrupt[p.L.PROGRESS]=p.L.wire(progress)
 try:change(None,{'raw':corrupt},[record])
 except ValueError:pass
 else:raise AssertionError('Prior event drift accepted')
 result=dict(status='ARTIFICIAL_TECH_BUCKETYEAR_SCHEMA_AND_MEMORY_TRANSACTION_PASSED',dynamic_cases_tested=[0,7,52,64],invalid_schema_rejected=rejected,new_scope_once=True,replay_noop=True,duplicate_and_prior_drift_rejected=True,calibration_not_credited=True,fiscal_index_byte_unchanged=True,real_formula_runs=0,official_write=False,fixture_not_business_acceptance=True)
 (c.HERE/'TEST_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
