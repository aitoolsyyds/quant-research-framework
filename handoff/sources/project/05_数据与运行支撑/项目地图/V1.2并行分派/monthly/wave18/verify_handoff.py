"""Recheck the isolated handoff and exercise the candidate patch on a copy."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from readonly_resume import CONTROLLER, HERE, ORIGINAL, SCOPE, checked, need, pin, read


def main():
    patch = HERE / "MONTH_WORKER_ARTIFACT.patch"
    candidate = HERE / "candidate/month_worker.py"
    release = read(ORIGINAL.parent / "RELEASE.json")
    original_ref = release["source"]["month_worker"]
    need(checked(original_ref) == ORIGINAL, "ORIGINAL_WORKER_DRIFT")
    candidate_ref = pin(candidate)
    operations = []
    with tempfile.TemporaryDirectory(prefix="patch-check-", dir=HERE) as directory:
        copied = Path(directory) / ORIGINAL.name
        shutil.copyfile(ORIGINAL, copied)
        for reverse, expected in ((False, candidate_ref), (True, original_ref)):
            command = ["/usr/bin/patch", "-s", "-p1", "-f", "-i", str(patch)]
            if reverse:
                command.append("-R")
            run = subprocess.run(command, cwd=directory, capture_output=True, text=True, check=True)
            actual = pin(copied)
            need((actual["sha256"], actual["bytes"]) == (expected["sha256"], expected["bytes"]), "PATCH_COPY_RESULT_DRIFT")
            operations.append({"argv": command, "exit": run.returncode, "sha256": actual["sha256"], "bytes": actual["bytes"]})
    need(checked(original_ref) == ORIGINAL, "ORIGINAL_WORKER_CHANGED_DURING_PATCH_TEST")

    report_path = HERE / "READBACK_EVIDENCE.json"
    report = read(report_path)
    verified_path = checked(report["recovered_verification"])
    record_path = checked(report["B_candidate_record_pending_central_acceptance"])
    same_shape_path = checked(report["same_shape_regression"])
    verified, record, regression = map(read, (verified_path, record_path, same_shape_path))
    producer = report["diagnosis"]["actual_ready"]
    checked(producer)
    receipt = read(checked(record["receipt"]))
    need(record["scope"] == verified["scope"] == report["scope"] == SCOPE and verified["status"] == "PASS"
         and producer == verified["ready"] and record["receipt"] == verified["B_receipt"]
         and producer in receipt["observed"]["pins"] and report["diagnosis"]["B_artifact_without_size"] in receipt["artifacts"]
         and record["formal_keys"] == verified["new_keys"] == verified["B_summary"]["full_keys"] == 31598
         and len(verified["parts"]) == 18 and record["independent_samples"] == verified["B_summary"]["sample_keys"] == 1464
         and verified["B_summary"]["differences"] == {"structure": 0, "sample": 0}
         and regression["full_and_short_forms_accepted"] and not record["effects"], "RECOVERED_RECORD_MISMATCH")
    for phase, ref in record["native"].items():
        native = read(checked(ref["exit"]))
        need(native["native_exit"] == native["supervisor_exit"] == 0 and native["adapter_pid"] == ref["pid"],
             f"NATIVE_EXIT_MISMATCH {phase}")
    month_exit = read(CONTROLLER / "month.exit.json")
    day_exit = read(CONTROLLER / "daily.exit.json")
    need(month_exit["native_exit"] == 1 and day_exit["native_exit"] == 0, "HISTORICAL_CONTROLLER_EXIT_CHANGED")

    print(json.dumps({"status": "PASS_PATCH_AND_HANDOFF_READBACK", "original": original_ref,
                      "candidate": candidate_ref, "patch": pin(patch), "patch_operations": operations,
                      "readback": pin(report_path), "verification": pin(verified_path),
                      "candidate_B_record": pin(record_path), "regression": pin(same_shape_path),
                      "original_outer_exit": {"month": month_exit["native_exit"], "daily": day_exit["native_exit"]},
                      "native_exit": {"compute": 0, "check": 0}, "formal_write": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
