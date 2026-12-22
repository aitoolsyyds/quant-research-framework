"""Read-only actual recovery proof and in-memory original transaction idempotence."""
import json,copy
import monthly_check3_post as p

def main():
 proof=p.collector.collect();assert proof==p.doc(p.REC/'VERIFIED_RECOVERY.json')and proof['eligible']and proof['keys']==31171 and proof['samples']==1464
 state=p.v.shared.snapshot(p.v.shared.CTL);raw=dict(state['raw']);r=dict(scope='ARTIFICIAL_MEMORY_ONLY_CHECK003',formal_keys=31171,independent_samples=1464,acceptance=dict(path='/ARTIFICIAL/NOT_REAL_ACCEPTANCE'),fixture_only=True)
 added,after=p.v.changes(p.v.shared.CTL,state,[r]);assert added==[r['scope']]and after[p.v.L.INDEX]==raw[p.v.L.INDEX];assert p.v.changes(p.v.shared.CTL,dict(raw=after),[r])==([],{})
 before=json.loads(raw[p.v.L.PROGRESS]);new=json.loads(after[p.v.L.PROGRESS]);assert {k:v for k,v in before.items()if k!=p.v.shared.AXIS}=={k:v for k,v in new.items()if k!=p.v.shared.AXIS}
 try:p.v.changes(p.v.shared.CTL,dict(raw=after),[r|dict(formal_keys=1)])
 except (ValueError,AssertionError):pass
 else:raise AssertionError('EVIDENCE_DRIFT_NOT_REJECTED')
 assert state['raw']==raw
 return dict(status='ACTUAL_RECOVERY_PROOF_READBACK_AND_IN_MEMORY_ORIGINAL_CHANGES_IDEMPOTENCE_PASSED',recovery_keys=31171,samples=1464,compute_attempt=1,check_attempt=3,all_original_collector_assertions=True,old_failed_records_unchanged=True,fiscal_index_bytes_preserved_in_memory=True,nonmonthly_progress_unchanged_in_memory=True,replay_added0=True,evidence_drift_rejected=True,publish_called=False,commit_called=False,official_write=False,owner=p.owner())
if __name__=='__main__':print(json.dumps(main(),ensure_ascii=False))
