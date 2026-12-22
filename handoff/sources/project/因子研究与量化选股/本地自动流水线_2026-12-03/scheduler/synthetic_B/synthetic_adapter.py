"""Deliberately adversarial synthetic worker/checker for the integration harness."""
import json
import os
from pathlib import Path
import sys
import time

from validate import STAGE, coverage, exclusive_json, file_bytes, receipt, scheduler_context

TASK_ID = os.environ.get("PIPELINE_TASK_ID", "")
IDENTITY = os.environ.get("PIPELINE_TASK_IDENTITY", "")
ATTEMPT = os.environ.get("PIPELINE_ATTEMPT", "")
EXPECTED = {"x": 3, "y": -1}


def commit_at(output):
    return output / "COMMIT.json"


def build_check(output, forged=False):
    if not forged:
        identity, final_path = scheduler_context(TASK_ID, IDENTITY)
    else:
        identity, final_path = IDENTITY, Path(os.environ["PIPELINE_RECEIPT"])
    target = commit_at(output)
    blob, pin = file_bytes(target, 4096)
    commit = json.loads(blob)
    if commit != dict(task_id=TASK_ID, values=EXPECTED, version="synthetic-v1"):
        raise ValueError("SYNTHETIC_INDEPENDENT_EXPECTATION_MISMATCH")
    doc = receipt(TASK_ID, identity,
                  dict(stage=STAGE, efficacy_authorized=False, family="SYNTHETIC", spec="synthetic-v1"),
                  coverage("full", 2, 2, 0), coverage("prespecified_sample", 2, 2, 0),
                  {"commit": "synthetic-v1"}, [pin], [pin],
                  dict(mode="exact", passed=True), ["Synthetic fixture only"])
    if final_path is None:
        raise ValueError("TEST_REQUIRES_SCHEDULER")
    exclusive_json(final_path, doc)


def compute(output, mode):
    output.mkdir(exist_ok=True)
    started = output / f"attempt_{ATTEMPT}.json"
    exclusive_json(started, dict(pid=os.getpid(), pgid=os.getpgid(0), attempt=ATTEMPT))
    if mode == "resumable":
        partial = output / "PART.json"
        if ATTEMPT == "1":
            exclusive_json(partial, {"x": 3})
            time.sleep(45)
        elif json.loads(partial.read_bytes()) != {"x": 3}:
            raise ValueError("SYNTHETIC_CHECKPOINT_CHANGED")
    elif mode == "slow":
        time.sleep(45)
    elif mode == "loud":
        for _ in range(256):
            print("L" * 4096, flush=True)
    elif mode == "fail":
        return 13
    elif mode == "sentinel":
        raise RuntimeError("FORBIDDEN_TEST_HELPER_RAN")
    values = {"x": 4, "y": -1} if mode == "bad_value" else EXPECTED
    exclusive_json(commit_at(output), dict(task_id=TASK_ID, values=values, version="synthetic-v1"))
    if mode == "forged":
        address = os.environ.get("PIPELINE_RECEIPT")
        if address:
            build_check(output, forged=True)
        else:
            exclusive_json(output / "untrusted_receipt.json", {"status": "passed", "complete": True})
    return 0


def main():
    role, destination, mode = sys.argv[1:]
    output = Path(destination)
    if role == "compute":
        return compute(output, mode)
    if role != "check":
        return 46
    if mode == "no_receipt":
        exclusive_json(output / "checker_did_run.json", {"ran": True})
        return 0
    build_check(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
