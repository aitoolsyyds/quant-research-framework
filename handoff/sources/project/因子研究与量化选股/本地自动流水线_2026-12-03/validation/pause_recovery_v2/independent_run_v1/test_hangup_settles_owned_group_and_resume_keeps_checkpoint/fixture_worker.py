"""Reuse the frozen synthetic checker with a single interruptible revalidation."""
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

import synthetic_adapter as fixture
from validate import pinned, require


def checked_native_pid(output):
    """Match the adapter PID in its result locator to an actual scheduler terminal proof."""
    receipt = Path(os.environ["PIPELINE_RECEIPT"])
    case_task = receipt.parent.parent
    state = case_task.parents[1]
    uri=(state/"pipeline.sqlite3").as_uri()+"?mode=ro"
    with sqlite3.connect(uri,uri=True) as db:
        row=db.execute("SELECT state,phase,calculated,identity,compute_attempts FROM tasks WHERE id=?",
                       (fixture.TASK_ID,)).fetchone()
    require(row and row[:4]==("checking","check",1,fixture.IDENTITY),"SYNTH_FIXTURE_UNSETTLED_COMPUTE")
    attempt=case_task/f"compute-{row[4]:03d}"
    exit_record=json.loads((attempt/"exit.json").read_bytes())
    require(exit_record["schema_version"]==2 and exit_record["phase"]=="compute"
            and exit_record["native_exit"]==0 and exit_record["reason"] is None,
            "SYNTH_FIXTURE_COMPUTE_EXIT")
    proofs={}
    for name in ("worker_launched","adapter_launched","worker_completed"):
        ref=exit_record["proofs"][name]
        require(ref["path"]==str(attempt/f"{name}.json"),"SYNTH_FIXTURE_PROOF_PATH")
        proofs[name]=json.loads(pinned(ref,8192))
    launched=proofs["worker_launched"]
    adapter=proofs["adapter_launched"]
    completed=proofs["worker_completed"]
    require(all(all(doc[k]==v for k,v in launched.items()) for doc in (adapter,completed))
            and completed["native_exit"]==0 and exit_record["claim_token"]==launched["claim_token"],
            "SYNTH_FIXTURE_PROOF_CHAIN")
    ready=json.loads((output/"PRODUCER_READY.json").read_bytes())
    producer_pid=ready["producer_pid"]
    require(producer_pid==exit_record["pid"]==exit_record["adapter_pid"]==adapter["adapter_pid"]==completed["adapter_pid"]
            and ready["invocation"]==f"invocation_baseline_{producer_pid}.json"
            and exit_record["supervisor_pid"]==launched["pid"]==launched["pgid"]!=producer_pid
            and exit_record["adapter_start_identity"]==adapter["adapter_start_identity"],
            "SYNTH_FIXTURE_PRODUCER_PID_DIFFERS_FROM_NATIVE_ADAPTER")
    invocation=json.loads((output/ready["invocation"]).read_bytes())
    require(invocation["pid"]==producer_pid and invocation["task_id"]==fixture.TASK_ID,
            "SYNTH_FIXTURE_INVOCATION_IDENTITY")
    fixture.exclusive_json(receipt.parent/"producer_pid_join.json",
                           {"producer_pid":producer_pid,"checker_pid":os.getpid(),
                            "supervisor_pid":launched["pid"],"native_exit":completed["native_exit"]})


def main():
    role, destination, mode = sys.argv[1:]
    output = Path(destination)
    if role == "compute" and mode in {"producer_pid","wrong_supervisor_pid"}:
        status=fixture.compute(output,"good")
        pid=os.getpid() if mode=="producer_pid" else os.getppid()
        name=f"invocation_baseline_{pid}.json"
        fixture.exclusive_json(output/name,{"pid":pid,"task_id":fixture.TASK_ID})
        fixture.exclusive_json(output/"PRODUCER_READY.json",{"producer_pid":pid,"invocation":name})
        return status
    if role == "check" and mode == "check_pid":
        checked_native_pid(output)
        fixture.build_check(output)
        return 0
    if role == "check" and mode == "hold_second":
        if os.environ["PIPELINE_ATTEMPT"] == "2":
            marker = output.parents[1]/"reuse_check_entered.json"
            fixture.exclusive_json(marker, dict(pid=os.getpid(), pgid=os.getpgid(0), attempt=2))
            time.sleep(45)
        fixture.build_check(output)
        return 0
    return fixture.main()


if __name__ == "__main__":
    sys.exit(main())
