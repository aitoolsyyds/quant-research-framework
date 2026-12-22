"""Verify the exact repaired Wave29 handoff without publishing or opening the production lock."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import os
import subprocess
import sys


HERE = Path(__file__).resolve().parent
BATCH = HERE.parent
MANAGED = BATCH / "managed_candidate"
sys.path.insert(0, str(MANAGED))
import custody


def pin(path):
    blob = path.read_bytes()
    return {"path": str(path), "bytes": len(blob), "sha256": sha256(blob).hexdigest()}


def load(source):
    spec = spec_from_file_location("_wave29_repaired_coordinator_readback", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check():
    outer_path = custody.DAY_OUTER / "RESULT.json"
    formal_path = custody.DAY_ADOPT / "FINAL_READBACK.json"
    source = pin(outer_path)
    formal = pin(formal_path)
    outer = json.loads(outer_path.read_bytes())
    assert source["sha256"] == custody.ARCHIVED_DAY36_HANDOFF_SHA
    assert custody.matches_day_month_handoff(outer, source, formal)
    assert not custody.matches_day_month_handoff(outer, source | {"sha256": "0" * 64}, formal)
    relabeled = outer | {"status": "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK"}
    assert not custody.matches_day_month_handoff(relabeled, source | {"sha256": "1" * 64}, formal)
    assert not custody.matches_day_month_handoff(outer | {"pair": ["other39-daily6.02.2024", "month61.33.2018"]},
                                                source, formal)
    assert not custody.matches_day_month_handoff(outer | {"job": "former-pair"}, source, formal)
    assert not custody.matches_day_month_handoff(outer, source, formal | {"sha256": "a" * 64})
    ready = json.loads((HERE / "AFTER_READONLY_PREVIEW.json").read_bytes())
    assert ready["status"] == "WAVE29_READ_ONLY_PREDECESSORS_VERIFIED"
    assert all(ready[k] is False for k in ("issued", "production_started", "production_lock_opened", "formal_written"))
    stage_path = MANAGED / "attempt-001/STAGING.json"
    stage = json.loads(stage_path.read_bytes())
    unsigned = json.loads((HERE / "UNSIGNED_PREVIEW.json").read_bytes())
    assert unsigned["status"] == "WAVE29_REVIEW_ONLY_UNSIGNED" and unsigned["production_started"] is False
    assert unsigned["order_binding"]["staging"] == pin(stage_path)
    assert unsigned["order_binding"]["predecessors"] == stage["predecessors"] == ready["predecessors"]
    assert (stage["scope"], stage["periods"], stage["expected_keys"], stage["expected_samples"]) == (
        "fiscal162.202101.202102", ["202101", "202102"], 861516, 5832)
    assert len(stage["prepared_manifest"]) == 709
    books = stage["predecessors"]["current_bookkeeping"]["books"]
    assert all(pin(Path(item["path"])) == item for item in books.values())
    assert not (stage_path.parent / "CONTROLLER_ORDER.json").exists()
    assert not (stage_path.parent / "controller_launch").exists()
    lock = unsigned["order_binding"]["shared_lock"]
    lock_path = Path(lock["path"])
    stat = lock_path.stat()
    assert (stat.st_dev, stat.st_ino) == (lock["device"], lock["inode"])
    status = subprocess.run(["lsof", "-nP", "-Fp", str(lock_path)], capture_output=True, check=False, text=True)
    assert status.returncode == 1 and not status.stdout.strip() and not status.stderr.strip()
    controller = load(BATCH / "controller_after_day03_month36.py")
    assert len(controller.released()) == 2
    original_parent = json.loads((custody.DAY_OUTER / "START.json").read_text())["pid"]
    assert controller.wait_for_pair(original_parent) == (formal, stage["predecessors"]["daily_month"]["release"])
    assert all(pin(Path(item["path"])) == item for item in books.values())
    assert pin(outer_path) == source and pin(formal_path) == formal
    print(json.dumps({"status": "passed", "at": datetime.now(timezone.utc).isoformat(),
                      "action": "readonly_and_unsigned_stage_readback", "prior_handoff": source,
                      "formal_pair": formal, "rejected": ["altered_legacy_status_receipt_digest",
                          "rehashed_relabeling", "wrong_pair", "wrong_job", "wrong_formal_result_reference"],
                      "stage": pin(stage_path), "unsigned": pin(HERE / "UNSIGNED_PREVIEW.json"),
                      "books_unchanged": books, "lock_inode_without_descriptors_at_observation": lock,
                      "native_controller_environment_matches": os.environ.get("CODEX_THREAD_ID") == custody.ISSUER,
                      "production_started": False, "production_lock_opened": False}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    check()
