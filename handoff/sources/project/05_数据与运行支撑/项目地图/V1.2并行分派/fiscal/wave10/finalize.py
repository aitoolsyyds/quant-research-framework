"""Return an evidence-backed terminal receipt for the frozen fiscal wave."""
from datetime import datetime
import json
from pathlib import Path

import run_pair as pair

A = pair.A


def main():
    h = pair.HOME
    stage = A.read(pair.STAGING)
    preparation = A.pin(h / "PREPARATION_RESULT.json")
    stage_pin = A.pin(pair.STAGING)
    job = (h / "queue_wait.exit").exists()
    reread = (h / "readback.exit").exists()
    assert job, "the ordered queue is still executing"
    queue_exit = int((h / "queue_wait.exit").read_text())
    read_exit = int((h / "readback.exit").read_text()) if reread else None
    passed = queue_exit == read_exit == 0 and (h / "VERIFICATION.json").is_file()
    verification = A.read(h / "VERIFICATION.json") if passed else None
    prerequisites = pair.prerequisites() if queue_exit == 75 else None
    status = "PASS" if passed else ("BLOCKED" if queue_exit == 75 else "ISSUES")
    recovery = h / "ADOPTION_REHEARSAL.json"
    adoption = A.read(recovery) if recovery.is_file() else None
    if passed:
        assert adoption and adoption["status"] == "PASS_PRIVATE_ORIGINAL_THREE_FILE_REPLAY"
        assert adoption["duplicate_additions"] == 0 and adoption["recovered"] == [pair.SCOPE]
        if not adoption["next_month_dependency"]["next_month_start_depended_on_fiscal_verification"]:
            status = "ISSUES"
    receipts = {}
    if pair.RUN.is_dir():
        for mode in ("compute", "check"):
            native_exit = pair.RUN / f"{mode}.exit.json"
            if native_exit.is_file():
                receipts[mode] = {"receipt": A.pin(native_exit), "metadata": A.read(native_exit)}
    handoff = [h / name for name in ("README.md","ADOPTION.md","PREPARATION_RESULT.json","STAGING.json","run_pair.py","queue_wait.py",
             "readback.py","finalize.py","queue.initial.json","queue_wait.log","queue_wait.exit","stage.log","stage.exit",
             "test_queue.py","test_queue.log","test_queue.exit","ACTUAL_QUEUE_HANDOFF.json","OCTOBER_CHECKPOINT.json","gate_before_predecessors.log",
             "gate_before_predecessors.exit","VERIFICATION.json","readback.log","readback.exit",
             "ADOPTION_BINDING.json","ADOPTION_REHEARSAL.json","CANDIDATE_RECORD.json","NEXT_MONTH_HANDOFF.json",
             "rehearse_adoption.py","rehearsal.log","rehearsal.exit","collector.patch","staged_post.py",
             "fiscal_recovery_201710.py","adoption-attempt1/rehearsal.log","adoption-attempt1/rehearsal.exit")]
    handoff.extend(pair.RUN / name for name in ("admission.json","final_live_readback.json",
                   "independent_comparison.json","compute.launch.json","compute.identity.json","compute.exit.json",
                   "check.launch.json","check.identity.json","check.exit.json","compute.log","check.log"))
    handoff.extend(pair.OUT / name for name in ("attempt.json","ledger.jsonl","RESULT_READY.json","result.json"))
    project_rel = str(h.relative_to(A.ROOT))
    commands = [{"command":f'.venv-qlib/bin/python -B -u "{project_rel}/run_pair.py" stage',
                 "exit_code":0,"log":A.pin(h/"stage.log")},
                {"command":f'.venv-qlib/bin/python -B -u "{project_rel}/run_pair.py" run {stage_pin["sha256"]}',
                 "exit_code":75,"log":A.pin(h/"gate_before_predecessors.log"),
                 "notes":"Prior jobs had no completion receipts. No attempt directory was created."},
                {"command":f'.venv-qlib/bin/python -B -u "{project_rel}/queue_wait.py" {stage_pin["sha256"]}',
                 "exit_code":queue_exit,"log":A.pin(h/"queue_wait.log")}]
    if reread:
        commands.append({"command":f'.venv-qlib/bin/python -B -u "{project_rel}/readback.py"',
                         "exit_code":read_exit,"log":A.pin(h/"readback.log")})
    if adoption:
        commands.append({"command":f'.venv-qlib/bin/python -B -u "{project_rel}/rehearse_adoption.py"',
                         "exit_code":int((h/"rehearsal.exit").read_text()),"log":A.pin(h/"rehearsal.log")})
        private = Path(adoption["private_copy"])
        handoff.append(private / "original_active_journal.json")
        handoff.extend(private / "control" / name for name in adoption["copy_final_sha256"])
    remaining = ["Controller independently checks isolated results and owns official publication",
                 "The successor monthly job's lock handoff passed. It started before the fiscal verification file existed; the dual prerequisite was not implemented.",
                 "All-key independent numeric recalculation, strict actual publication PIT, and factor efficacy remain outside this wave"]
    if not passed:
        remaining.insert(0,"Complete the directed predecessor and lock conditions or recover the isolated failure before counting this scope.")
    result = {
        "status":status,"stage":"FISCAL162 frozen October–November 2017 plus ordered isolation",
        "at":datetime.now().astimezone().isoformat(),"scope":pair.SCOPE,"planned_keys":stage["expected_keys"],
        "planned_samples":stage["expected_samples"],"prepared":stage["planned_io"],"preparation":preparation,
        "official_before_and_exclusions":stage["baseline"],"readback":None if not passed else A.pin(h/"VERIFICATION.json"),
        "business_evidence":None if not passed else {"months":verification["structure"],"keys":verification["keys"],
            "samples":verification["prespecified_samples"],"differences":verification["prespecified_differences"],
            "payload_count":len(verification["payload_pins"]),"predecessors":verification["predecessors"]},
        "clickup_keys":["02:F03-03"],"clickup_task_id":"14znrcgtw53","working_directory":str(A.ROOT),
        "controller_chat":"REF_REDACTED",
        "worker_chat":"REF_REDACTED",
        "commands":commands,"deliverables":[A.pin(p) for p in handoff if p.is_file()],
        "native_exits":receipts,"prerequisites_at_block":prerequisites,
        "production_status": "PASS" if passed else status,
        "isolated_adoption_status": None if not adoption else "PASS",
        "adoption_rehearsal": None if not adoption else A.pin(recovery),
        "adoption_binding": None if not adoption else adoption["adoption_binding"],
        "candidate_record": None if not adoption else adoption["candidate"],
        "next_month_dependency": None if not adoption else adoption["next_month_dependency"],
        "resolved_first_rehearsal_failure": {
            "log": A.pin(h/"adoption-attempt1/rehearsal.log"),
            "exit_code": int((h/"adoption-attempt1/rehearsal.exit").read_text()),
            "correction": "Use Path keys to check physical payload references in the original v4 closure."
        },
        "required_input_hashes":{"prepared_plan":stage_pin,"frozen_native_preflight":stage["native_preflight"],
                                 "policy":stage["policy"],"expectations":stage["expected"]},
        "old_process_signals":0,"original_sqlite_writes":0,"formal_writes":0,"clickup_writes":0,"remaining":remaining,
    }
    out = h / "RESULT.json"
    A.save(out, result)
    for ref in A.read(out)["deliverables"]:
        A.checked(ref)
    print(json.dumps(A.pin(out), ensure_ascii=False))


if __name__ == "__main__":
    main()
