"""Freeze this delivery after independently reading back the owned scheduler receipts."""
from collections import Counter
import json
from pathlib import Path
from common import FAMILY, HERE, MIB, STAGE, VERSION, doc, publish, read, require


def main():
    _, state = doc(HERE/"synthetic_state/status.json")
    require(state["counts"]["passed"]==state["counts"]["check_passed"]==4 and not state["issues"],
            "SYNTHETIC_TERMINAL_STATE")
    task_evidence=[]
    outcomes=Counter()
    files = [
        "README.md","common.py","supply.py","project.py","calculate.py","check.py","fixtures.py","register_synthetic.py",
        "check_boundaries.py","plan.py","finalize.py","frozen_dependencies.json","synthetic_policy.json","synthetic_tasks.json",
        "synthetic_plan.log","synthetic_state/status.json","formal_schedule.json","first_month_readset.json",
        "planning_control_ledger.json",
    ]
    for f in sorted((HERE/"synthetic_outputs").glob("*.json")):
        out, value = doc(f)
        base = HERE/"synthetic_state"/"attempts"/("mom2_"+f.stem)
        compute, c = doc(base/"compute-001"/"exit.json")
        check, k = doc(base/"check-001"/"exit.json")
        receipt, r = doc(base/"check-001"/"receipt.json")
        require(c["native_exit"]==k["native_exit"]==0 and c["adapter_pid"]==value["invocation"]["pid"]
                and r["complete"] is True and r["artifacts"]==[out] and
                r["observed"]["counts"]["numeric"]["checked"]==10, "PUBLISHED_FIXTURE_EVIDENCE")
        outcomes.update(value["state_counts"])
        task_evidence.append(dict(task="mom2_"+f.stem,compute=compute,check=check,receipt=receipt,result=out,
                                  compute_pid=c["adapter_pid"],check_pid=k["adapter_pid"],
                                  compute_native_exit=c["native_exit"],check_native_exit=k["native_exit"]))
        files += [str(Path(x["path"]).relative_to(HERE)) for x in (compute,check,receipt,out)]
        files += [str(Path(v["path"]).relative_to(HERE)) for d in (c,k) for v in d["proofs"].values()]
    files += [str(p.relative_to(HERE)) for p in sorted((HERE/"synthetic_inputs").glob("*.json"))]
    verification = publish(HERE/"native_verification.json",dict(
        scope="ARTIFICIAL_ONLY_CALCULATION_CORRECTNESS",stage=STAGE,family=FAMILY,execution_version=VERSION,
        terminal_tool={"pty_session":20493,"start_chunk":"ccac0e"}, artificial_jobs=task_evidence,
        fixture_keys=sum(outcomes.values()),case_counts=dict(outcomes),boundary_checks={
            "actual_pid":32520,"tool_chunk":"ead589","native_exit":0,
            "passed":18,"real_body_opens":0},
        planning={"actual_pid":31884,"tool_chunk":"8c750c","exit":0,"active_control_bytes":125910156},
        retained_issues=[
            "Initial system Python import had pandas/NumPy binary mismatch (c645a8, exit 1); reran with existing pinned project venv.",
            "Planning control runs first rejected native array ordering (815692), then controls array shape (b57953). Both exited before publication. Current ID-key comparison and distinguished metadata selector passed.",
        ],
        real_factor_calls=0,real_inputs_body_opened=0,efficacy_started=False))
    files.append(Path(verification["path"]).name)
    ready_plan = publish(HERE/"runtime_registration.json",dict(
        stage=STAGE,family=FAMILY,version=VERSION,registered_scope="ARTIFICIAL_ONLY",
        synthetic_compute="calculate.py --synthetic",synthetic_check="check.py",
        config="synthetic_tasks.json",policy="synthetic_policy.json",
        real_candidate=dict(execution_enabled=False,planner="first_month_readset.json",
                            supply="project.v16_terminal and project.d74_volume",
                            reusable_compute="calculate.calculate(REAL_PREPARED packet)",
                            pending=["Exact compressed projection read budget and guarded packet generation",
                                     "Freeze independent real numeric expectations and adopt the real check entry",
                                     "Run the first 201001 computation and check under the local scheduler"])))
    files.append(Path(ready_plan["path"]).name)
    members=[read(HERE/name,16*MIB)[0] for name in sorted(set(files))]
    manifest=publish(HERE/"delivery_manifest.json",dict(
        status="SYNTHETIC_AND_READSET_READY",scope="Two sources; no historical calculation run",members=members,
        member_count=len(members),effects_authorized=False))
    require(all(read(x["path"],16*MIB)[0]==x for x in members),"FINAL_READBACK")
    ready=publish(HERE/"MONTHLY_OTHER_READY.json",dict(
        status="TWO_MOMENTUM_ADAPTERS_SYNTHETIC_VERIFIED_REAL_READSET_PLANNED",manifest=manifest,
        release_scope="ARTIFICIAL_ONLY",formal_keys=979354,first_month_planned_keys=5190,
        synthetic_verified_keys=40,real_tasks_registered=0,efficacy_started=False))
    print(json.dumps(dict(ready=ready,manifest=manifest,checks=verification,members=len(members),status=dict(outcomes))))


if __name__ == "__main__":
    main()
