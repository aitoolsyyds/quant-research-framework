"""No-data child for the production/comparison capacity test."""
import json
import os
from pathlib import Path
import sys
from time import sleep,time_ns


def main():
    action,out,task_kind=sys.argv[1:]
    out=Path(out)
    receipt=Path(os.environ["PIPELINE_RECEIPT"])
    ident=os.environ["PIPELINE_TASK_IDENTITY"]
    task=os.environ["PIPELINE_TASK_ID"]
    if action=="compute":
        sleep(.56 if task_kind=="heavy" else .18)
        out.write_text(json.dumps({"origin":"ARTIFICIAL","pid":os.getpid(),"form":task_kind,"value":7,"end":time_ns()}))
        return
    check=receipt.parent
    outcome=json.loads((check.parent/"compute-001/exit.json").read_bytes())
    actual=json.loads(out.read_bytes())
    assert outcome["phase"]=="compute" and outcome["native_exit"]==0 and outcome["pid"]==outcome["adapter_pid"]==actual["pid"]
    sleep(.47)
    from hashlib import sha256
    pin=dict(path=str(out),sha256=sha256(out.read_bytes()).hexdigest())
    categories={v:dict(mode=k,checked=1,expected=1,differences=0) for v,k in
                [("structure","full"),("numeric","prespecified_sample")]}
    receipt.write_text(json.dumps(dict(schema_version=1,status="passed",complete=True,task_id=task,task_identity=ident,
        scope=dict(stage="calculation_correctness_only",family="FISCAL162" if task_kind=="heavy" else "MONTHLY_MOM2",
                   efficacy_authorized=False),observed=dict(counts=categories,pins=[pin],versions={"plain_fixture":1}),
        comparison=dict(mode="exact",passed=True),artifacts=[pin],limitations=["artificial process test"])))


if __name__=="__main__":
    main()
