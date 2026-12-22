"""Source-only preparation for exit-unknown evidence; no live writer/lease/result mutation."""
from pathlib import Path
from hashlib import sha256
import json
H=Path(__file__).resolve().parent;G=H.parent;REC=G/'fiscal201606_201607_recovery_v1';OBS=G/'fiscal29543_orphan_observer_v1';TASK='fiscal162.201606.201607'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
if __name__=='__main__':
 stateplan=json.loads((REC/'STATE_RESTORE_PLAN.json').read_text());stateplan['status']='EXACT56_ORPHAN_UNKNOWN_PRODUCER_TRUE_CHECK0_ADOPTION_DEPENDENCY';stateplan['release_dependency']='ORPHAN_COMPUTE_UNKNOWN_TRUE_CHECK0_ROOT_ADOPTION_AND_OBSERVER_RELEASE'
 with(H/'STATE_RESTORE_PLAN.json').open('x')as f:json.dump(stateplan,f,indent=2);f.write('\n')
 paths=[REC/'RELEASE.json',REC/'CODE_RELEASE.json',REC/'RECOVERY_PLAN.json',REC/'binding.py',REC/'verify.py',REC/'state_restore.py',G/'fiscal_partial_recovery/recover.py',G/'fiscal_partial_recovery/mixed_compare.py',G/'fiscal_partial_recovery/supervise.py',G/'fiscal_recovery_posting/posting.py',OBS/'RELEASE.json',OBS/'PLAN.json',OBS/'LEASE_STARTED.json',OBS/'ROOT_WATCH_DISPATCH.json',REC/'native'/TASK/'compute.launch.json',H/'STATE_RESTORE_PLAN.json']
 launch=json.loads(paths[-2].read_text());plan=dict(status='ORPHAN_FISCAL_POSTHOC_READBACK_SOURCE_ONLY_NOT_EXECUTED',target_identity=launch['identity'],compute_launch=pin(paths[-2]),observer_lease=pin(OBS/'LEASE_STARTED.json'),observer_dispatch=pin(OBS/'ROOT_WATCH_DISPATCH.json'),pins=[pin(p)for p in paths],full_keys=765450,prespecified_cases=5832,compute_native_exit=None,require_source_gone_and_full_produced=True,check_cap=2<<30,threads=2,state_apply_requires_observer_released=True,official_write=False)
 with(H/'PLAN.json').open('x')as f:json.dump(plan,f,indent=2);f.write('\n')
 print('ORPHAN_SOURCE_METADATA_ONLY_NO_LEASE_NO_FORMULA')
