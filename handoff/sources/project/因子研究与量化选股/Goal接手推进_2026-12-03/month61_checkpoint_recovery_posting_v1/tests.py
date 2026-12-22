"""Real completed checkpoint record/provenance plus memory-only original writer test."""
import json
from unittest.mock import patch
import checkpoint_monthly_post as p

def main():
 proof=p.collector.collect();assert proof==p.doc(p.REC/'VERIFIED_RECOVERY.json')and proof['eligible']and proof['keys']==35075 and proof['retained_keys']==12993 and proof['samples']==1464
 actual_root=p.pin(p.REC/'ROOT_RECOVERY_ADOPTION.json')
 with patch.object(p,'posted',return_value=set()):record=p.checkpoint_record(actual_root)[0]
 assert record['native']['compute']['attempt']==record['native']['check']['attempt']==2 and record['checkpoint_recovery']['prior_adapter_exit']==1 and record['checkpoint_recovery']['prior_supervisor_exit_observed']is False and record['checkpoint_recovery']['root_recovery_adoption']==actual_root and record['checkpoint_recovery']['new_keys']==22082
 r=p.doc(p.context.STATE/'attempts'/p.ID/'check-002/receipt.json');assert record['checkpoint_recovery']['comparison']==r['comparison']and r['observed']['counts']['structure']==dict(mode='full',checked=35075,expected=35075,differences=0)and r['observed']['counts']['numeric']==dict(mode='prespecified_sample',checked=1464,expected=1464,differences=0)
 for ref in proof['evidence']:p.checked(ref)
 state=p.v.shared.snapshot(p.v.shared.CTL);raw=dict(state['raw']);fixture=record|dict(scope='ARTIFICIAL_MEMORY_CHECKPOINT_POST_ONLY');added,after=p.v.changes(p.v.shared.CTL,state,[fixture]);assert added==[fixture['scope']]and p.v.changes(p.v.shared.CTL,dict(raw=after),[fixture])==([],{})and after[p.v.L.INDEX]==raw[p.v.L.INDEX]
 before=json.loads(raw[p.v.L.PROGRESS]);new=json.loads(after[p.v.L.PROGRESS]);assert {k:v for k,v in before.items()if k!=p.v.shared.AXIS}=={k:v for k,v in new.items()if k!=p.v.shared.AXIS}
 try:p.v.changes(p.v.shared.CTL,dict(raw=after),[fixture|dict(formal_keys=1)])
 except (AssertionError,ValueError):pass
 else:raise AssertionError('DRIFT_NOT_REJECTED')
 return dict(status='REAL_CHECKPOINT_RECORD_PROVENANCE_AND_MEMORY_IDEMPOTENCE_PASSED',keys=35075,samples=1464,retained=12993,new=22082,real_record_builder_exercised=True,actual_root_result_adoption=actual_root,comparison_all_fields_preserved=True,original_full_collector_revalidated=True,old_adapter_exit1_and_unknown_supervisor_preserved=True,index_byte_unchanged_in_memory=True,replay_added0=True,drift_rejected=True,publish_called=False,commit_called=False,official_write=False,owner=p.owner())
if __name__=='__main__':print(json.dumps(main(),ensure_ascii=False))
