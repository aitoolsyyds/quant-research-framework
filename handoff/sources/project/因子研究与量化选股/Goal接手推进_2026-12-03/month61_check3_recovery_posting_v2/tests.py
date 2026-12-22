"""Read-only actual recovery proof and in-memory original transaction idempotence."""
import json,copy
from unittest.mock import patch
import monthly_check3_post as p

def main():
 proof=p.collector.collect();assert proof==p.doc(p.REC/'VERIFIED_RECOVERY.json')and proof['eligible']and proof['keys']==31171 and proof['samples']==1464
 receipt=p.doc(p.context.STATE/'attempts'/p.ID/'check-003/receipt.json');comparison=p.validate_comparison(receipt['comparison']);assert comparison['max_abs_error']==6.15341111398493e-14 and comparison['max_abs_error']<=comparison['abs']
 # Real source receipt/native proof branch, using the preserved v1 ROOT reference only in memory.
 prior_adoption=p.pin(p.G/'month61_check3_recovery_posting_v1/ROOT_ADOPTION.json')
 with patch.object(p,'posted_slots',return_value=set()):record=p.recovery_record(prior_adoption)[0]
 assert record['formal_keys']==31171 and record['native']['compute']['attempt']==1 and record['native']['check']['attempt']==3 and record['check_recovery']['comparison']==receipt['comparison']
 for key,value in [('max_abs_error',float('nan')),('max_abs_error',-1.0),('max_abs_error',1e-9),('abs',1e-9),('rel',1e-6),('passed',False)]:
  try:p.validate_comparison(comparison|{key:value})
  except AssertionError:pass
  else:raise AssertionError('COMPARISON_DRIFT_NOT_REJECTED')
 state=p.v.shared.snapshot(p.v.shared.CTL);raw=dict(state['raw']);r=dict(scope='ARTIFICIAL_MEMORY_ONLY_CHECK003',formal_keys=31171,independent_samples=1464,acceptance=dict(path='/ARTIFICIAL/NOT_REAL_ACCEPTANCE'),fixture_only=True)
 added,after=p.v.changes(p.v.shared.CTL,state,[r]);assert added==[r['scope']]and after[p.v.L.INDEX]==raw[p.v.L.INDEX];assert p.v.changes(p.v.shared.CTL,dict(raw=after),[r])==([],{})
 before=json.loads(raw[p.v.L.PROGRESS]);new=json.loads(after[p.v.L.PROGRESS]);assert {k:v for k,v in before.items()if k!=p.v.shared.AXIS}=={k:v for k,v in new.items()if k!=p.v.shared.AXIS}
 try:p.v.changes(p.v.shared.CTL,dict(raw=after),[r|dict(formal_keys=1)])
 except (ValueError,AssertionError):pass
 else:raise AssertionError('EVIDENCE_DRIFT_NOT_REJECTED')
 assert state['raw']==raw
 return dict(status='ACTUAL_RECOVERY_PROOF_READBACK_AND_IN_MEMORY_ORIGINAL_CHANGES_IDEMPOTENCE_PASSED',recovery_keys=31171,samples=1464,compute_attempt=1,check_attempt=3,all_original_collector_assertions=True,old_failed_records_unchanged=True,fiscal_index_bytes_preserved_in_memory=True,nonmonthly_progress_unchanged_in_memory=True,replay_added0=True,evidence_drift_rejected=True,real_receipt_record_builder_exercised=True,comparison_all_fields_preserved=True,actual_max_abs_error=comparison['max_abs_error'],comparison_negative_cases=6,v1_adoption_reference_used_only_in_memory=True,publish_called=False,commit_called=False,official_write=False,owner=p.owner())
if __name__=='__main__':print(json.dumps(main(),ensure_ascii=False))
