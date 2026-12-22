"""Package terminal evidence without writing outside wave8."""
from datetime import datetime
from pathlib import Path

import run_pair as r

A = r.A
ROOT = r.HOME.relative_to(A.ROOT)
COMMAND = ".venv-qlib/bin/python -B -u"


def command(args, stem):
    return {"command": f"{COMMAND} {args}",
            "exit_code": int((r.HOME / f"{stem}.exit").read_text()),
            "log": A.pin(r.HOME / f"{stem}.log")}


def main():
    stage = A.read(r.STAGING)
    stage_sha = A.pin(r.STAGING)["sha256"]
    commands = [
        command(f'"{ROOT}/run_pair.py" stage', "stage"),
        command(f'"{ROOT}/run_pair.py" run {stage_sha}', "run"),
    ]
    run_status = commands[-1]["exit_code"]
    readback_code = r.HOME / "readback.exit"
    if readback_code.exists():
        commands.append(command(f'"{ROOT}/readback.py"', "readback"))
    verified = None
    proof_path = r.HOME / "VERIFICATION.json"
    if proof_path.exists() and commands[-1]["exit_code"] == 0 and readback_code.exists():
        verified = A.read(proof_path)
    status = "PASS" if verified else "BLOCKED" if run_status == 75 else "ISSUES"

    project_inputs = [stage["wave5_plan"], stage["frozen_policy"], stage["wrapper"],
                      stage["producer"], stage["independent_adapter"], stage["comparator"]]
    artifacts = ["run_pair.py", "readback.py", "finalize.py", "README.md", "STAGING.json", "stage.log",
                 "stage.exit", "run.log", "run.exit", "run.attempt1.log", "run.attempt1.exit", "STAGING.attempt1.json",
                 "ACTIVE.initial.json", "CONCURRENT_LOCK_READBACK.json", "JUNE_CHECKPOINT.json", "readback.log", "readback.exit",
                 "VERIFICATION.json", "readback.attempt1.log", "readback.attempt1.exit"]
    for phase in ("compute", "check"):
        artifacts.extend(f"run-001/{phase}.{name}" for name in ("log", "launch.json", "identity.json", "exit.json"))
    artifacts += ["run-001/admission.json", "run-001/final_live_readback.json",
                  "run-001/independent_comparison.json", "run-001/output/RESULT_READY.json",
                  "run-001/output/result.json", "run-001/output/attempt.json", "run-001/output/ledger.jsonl"]
    catalog = [A.pin(p) for name in artifacts if (p := r.HOME / name).is_file()]
    remaining = [
        "Controller must independently validate and publish via the original collector and three-file transaction.",
        "The older source task state and lease remain stopped, with original native terminal exit unknown.",
        "Strict actual-publication PIT, all-key independent arithmetic, and factor effectiveness remain outside this batch."
    ]
    if not verified:
        remaining.insert(0, "Resolve the actual failure or lock availability before counting the scope. Preserve staged and native artifacts and qualify any reusable bucket with hashes.")
    native = {}
    for phase in ("compute", "check"):
        exit_path = r.RUN / f"{phase}.exit.json"
        if exit_path.is_file():
            native[phase] = A.read(exit_path)
    receipt = {
        "status": status, "stage": "FISCAL162 isolated fresh 201706–201707",
        "at": datetime.now().astimezone().isoformat(), "scope": r.SCOPE,
        "worker_chat": "REF_REDACTED",
        "controller_chat": "REF_REDACTED",
        "clickup_keys": ["02:F03-03"], "clickup_task_id": "14znrcgtw53",
        "working_directory": str(A.ROOT), "write_scope": str(r.HOME), "commands": commands,
        "input_evidence": {"source_pins": project_inputs, "prepared_manifest_in": A.pin(r.STAGING),
           "prepared_files": len(stage["prepared"]), "prepared_bytes": stage["numeric_sources"]["compute_prepared_bytes"],
           "expected_oracles": stage["numeric_sources"]["oracle_paths_check_only"], "calendar": stage["calendar"],
           "original_old_run_ledger": stage["live"]["old_june_ledger"], "frozen_task_identity": stage["live"]["task_identity"],
           "excluded_formal_pairs": stage["live"]["excluded"]},
        "deliverables": catalog, "actual_native_exits": native,
        "preserved_pre_launch_failure": {"exit_code": int((r.HOME / "run.attempt1.exit").read_text()),
           "proof": A.pin(r.HOME / "run.attempt1.log"), "started_production": False,
           "resolution": "Normalize process IDs used as JSON object keys to strings before comparing frozen and live identity snapshots."},
        "preserved_readback_failure": {"exit_code": int((r.HOME / "readback.attempt1.exit").read_text()),
           "proof": A.pin(r.HOME / "readback.attempt1.log"),
           "resolution": "Read the unchanged native result using the field it emits, official_posted. Both native exit 0 receipts were preserved and the run was not restarted."},
        "business_evidence": None if verified is None else {
            "months": verified["structure"], "structure_keys": verified["keys"], "prespecified_samples": verified["prespecified_samples"],
            "prespecified_differences": verified["prespecified_differences"], "parquets": len(verified["payload_pins"]),
            "commits": sum(map(len, verified["commit_pins"].values())), "native": verified["native"],
            "read_scope": verified["observed_approved_io"], "official_index": verified["official_unchanged"],
            "verification": A.pin(proof_path),
        },
        "formal_posted": False, "live_scheduler_write_or_signal": False, "clickup_write": False,
        "remaining": remaining,
    }
    path = r.HOME / "RESULT.json"
    A.save(path, receipt)
    for proof in A.read(path)["deliverables"]:
        A.checked(proof)
    print(status, A.pin(path))


if __name__ == "__main__":
    main()
