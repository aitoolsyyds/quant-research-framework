"""Rehearse the new original pair metadata staging in an isolated fixture."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE=Path(__file__).resolve().parent
M=HERE/"managed_pair_candidate"
sys.path.insert(0,str(M))
import contract as N
from fiscal_gate import no_shared_access, Pending, custody
import prepare_pair as P
from scope_preview import frozen, INPUTS

scope=frozen()
root=Path(mkdtemp(prefix="private-custody-fixture-",dir=HERE)).resolve()
run=root/"private-stage"
run.mkdir()
launch_home=root/"private-fiscal"/"managed_candidate"/"attempt-001"
adopt=root/"private-fiscal"/"adoption_candidate"
private_home=root/"private-native-owners"
expected_id="isolated-stage-fixture"


def save(path,obj):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(obj,ensure_ascii=False)+"\n")
    return N.pin(path)


state=N.read_pin(N.pin(INPUTS/"QUEUE_SCAN.json"))
fiscal=save(adopt/"FINAL_READBACK.json",{"status":"PRIVATE_FISCAL132_CANDIDATE"})
save(adopt/"FORMAL_ACCEPTANCE.json",{"fixture":True})
staged=save(launch_home/"STAGING.json",{"fixture":True})
a=save(launch_home/"run-001/compute.launch.json",{"fixture":True})
admission=save(launch_home/"run-001/admission.json",{"fixture":True})
actual=save(launch_home/"controller_launch/NATIVE_TERMINAL_READBACK.json",{"staging":staged,"native":{"compute":{"launch":a}}})
launch=save(launch_home/"controller_launch/LAUNCH.json",{"fixture":True})
wait=save(launch_home/"controller_launch/WAIT.json",{"launch":launch})
clock=datetime.now(timezone.utc).isoformat()
chain={"fiscal":{"final":fiscal,"actual_native":actual,"actual_native_wait":wait},"shared_lock":scope["shared_lock"],
       "previous_pair":scope["prior_pair"],"books":state["formal_three_books"],"month29":{"private":True},
       "cross_if_preceded":{"private":True},"last_predecessor_released_at":clock}
launcher=save(launch_home.parent/"managed.py",{"fixture":True})
save(run/"QUEUE_SCAN.json",state)
for name in N.CODE:
    (run/name).write_bytes((M/name).read_bytes())
day=private_home/"day03"
month=private_home/"month36"
with patch.multiple(P,HERE=run,INPUTS=run/"PAIR_INPUTS.json",CUSTODY=run/"PREDECESSORS.json",ISSUER=expected_id,
         FHOME=launch_home,WAVE27=Path(launcher["path"]),DAY_OWNER=day,MONTH_OWNER=month,
         CLAIM=run/"PAIR_ISSUED.json",BRANCHES=run/"branches",DAY_RESULT=run/"NATIVE_RESULT.json"), \
     patch.multiple(N,HERE=run,ISSUER=expected_id,FHOME=launch_home,DAY_OWNER=day,DAY_OUT=day/"outputs/real_first",MONTH_OWNER=month), \
     patch.object(P,"custody",return_value=chain), patch.object(P,"observed_openers",return_value=[]), \
     patch.dict(os.environ,{"CODEX_THREAD_ID":expected_id}):
    first=P.staged(write=True)
    second=P.staged(write=True)
    assert first==second
    c,digest,refs,di,_,mi,_,queue=N.contract()
    assert c["pair"]==N.PAIR and (c["daily"]["keys"],c["month"]["keys"])==(62856,27999)
    assert (c["daily"]["samples"],c["month"]["samples"])==(72,1464)
    assert refs["custody"]==N.pin(run/"PREDECESSORS.json") and queue["fiscal132"]==fiscal
    assert set(x["path"] for x in di) & set(x["path"] for x in mi)=={scope["public_shared_input"]["path"]}
    assert not day.exists() and not month.exists() and not (run/"PAIR_ISSUED.json").exists()
    assert N.contract()[1]==digest
    held=patch.object(P,"observed_openers",return_value=[98765])
    with held:
        try:
            P.staged(write=False)
        except Pending as why:
            assert str(why)=="SHARED_PRODUCTION_INODE_NOT_IDLE"
        else:
            raise AssertionError("Competing inode owner did not defer staging")
print(json.dumps({"status":"PASS_ORIGINAL_DAY03_MONTH36_PRIVATE_STAGE_AND_CONTRACT",
                  "plans":scope["plans"],"private":str(root),"contract_sha256":digest,
                  "private_stage_repeat_identical":True,"actual_predecessor_fixture":True,
                  "production_lock_opened":False,"production_started":False,"formal_written":False,
                  "issued":False},ensure_ascii=False,indent=2))
