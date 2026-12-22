"""Exercise the new A/B custody checks with private, synthetic wait records."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from unittest.mock import patch

import verify as b


def write(file, body):
    file.write_text(json.dumps(body, indent=2) + "\n")
    return b.fingerprint(file)


def refused(action, message):
    try:
        action()
    except ValueError as exc:
        assert str(exc) == message, str(exc)
        return message
    raise AssertionError("expected gate refusal")


def proof(root, old):
    path = root / "fresh-002"
    board = path / "controller_launch"
    board.mkdir(parents=True)
    reached = datetime(2026, 12, 8, 18, 10, tzinfo=timezone.utc)
    stamp = lambda seconds: (reached + timedelta(seconds=seconds)).isoformat()
    run = root / "retry.py"
    entry = write(run, "private synthetic entry not invoked")
    stage = write(root / "STAGING.json", {
        "scope": b.SCOPE, "entry": entry, "test_only": True, "production_output": str(path / "buckets"),
        "original": {"old_order": old["old_order"], "old_parent_wait": old["old_parent_wait"]},
        "policy": {"formal_write": False}, "runtime": {"libraries": []},
    })
    order = write(root / "CONTROLLER_ORDER.json", {
        "schema": b.SCOPE, "stage": stage, "issuer_chat": b.OWNER, "status": "RELEASED_FOR_THIS_SCOPE",
        "entry": entry, "old_order": old["old_order"], "failed_parent_wait": old["old_parent_wait"],
        "new_owner": str(path / "buckets"), "buckets": list(b.BUCKETS),
        "D74_body_reads_allowed": False, "raw_vendor_body_reads_allowed": False,
        "same_inode": old["same_inode"], "start_at": stamp(0), "end_at": stamp(40),
    })
    rows = []
    for bucket in b.BUCKETS:
        current = path / "buckets" / f"bucket_{bucket:02d}" / "run1"
        current.mkdir(parents=True)
        before = old["buckets"][str(bucket)]
        files = []
        for name, ref in before["files"].items():
            new = current / name
            shutil.copyfile(ref["path"], new)
            files.append({"name": name, "old": ref, "new": b.fingerprint(new)})
        rows.append({"bucket": bucket, "old_owner": before["owner"], "new_owner": str(current.parent), "files": files})
    handoff = write(board / "WINDOW_HANDOFF.json", {"scope": b.SCOPE, "old_order": old["old_order"],
                                                    "old_parent_wait": old["old_parent_wait"], "rows": rows})
    launch = write(board / "LAUNCH.json", {
        "scope": b.SCOPE, "source": "ACTUAL_CHILD_LAUNCH", "pid": 70001, "at": stamp(1),
        "identity": [70001, "synthetic-parent-identity"], "stage": stage, "order": order,
        "old_order": old["old_order"], "argv": ["python", "-B", str(run), "run", stage["sha256"], order["sha256"]],
    })
    write(board / "LEASE.json", {"at": stamp(2), "pid": 70001, "identity": [70001, "synthetic-parent-identity"],
                                 "stage": stage, "order": order, "old_order": old["old_order"],
                                 "same_inode": old["same_inode"], "window_handoff": handoff})
    parent = {"scope": b.SCOPE, "source": "ACTUAL_PARENT_WAIT", "pid": 70001, "at": stamp(20), "native_exit": 0,
              "launch": launch, "window_handoff": handoff,
              "stdout": write(board / "native.stdout", "fixture"), "stderr": write(board / "native.stderr", "")}
    write(board / "WAIT.json", parent)
    for bucket in b.BUCKETS:
        child = board / f"bucket_{bucket:02d}"
        child.mkdir()
        pid = 70010 + bucket
        launched = write(child / "LAUNCH.json", {
            "scope": bucket, "source": "ACTUAL_CHILD_LAUNCH", "pid": pid, "parent_pid": 70001, "at": stamp(3),
            "identity": [pid, "synthetic-child-identity"],
            "argv": ["python", "-B", str(run), "child", str(bucket), "8", stage["sha256"], order["sha256"]],
        })
        write(child / "WAIT.json", {"scope": bucket, "source": "OWN_SUBPROCESS_WAIT", "pid": pid, "at": stamp(10),
                                   "native_exit": 0, "launch": launched, "stdout": write(child / "native.log", "")})
        write(child / "IDENTITY.json", {
            "scope": bucket, "at": stamp(4), "pid": pid, "parent_pid": 70001, "stage": stage, "order": order,
            "old_order": old["old_order"], "window_handoff": handoff, "same_inode": old["same_inode"],
        })
        write(child / "BODY_OPEN_AUDIT.json", {
            "bucket": bucket, "expected_exit": 0, "window_handoff": handoff,
            "D74_body_opens": 0, "raw_vendor_body_opens": 0, "denied_input_attempts": [], "public_libraries": [],
            "cached_window_open_count": 1, "copied_oracle_open_count": 1,
            "cached_window_opened": str(path / "buckets" / child.name / "run1/window.parquet"),
        })
    return board, parent, rows


def main():
    old, _ = b.failed_first_pass()
    output = b.HERE / "PRIVATE_GATE_VERIFICATION.json"
    results = {}
    with TemporaryDirectory(dir=b.HERE, prefix="isolated-gates-") as scratch, patch.object(b.first, "process_identity", return_value=None):
        root = Path(scratch)
        results["missing_parent"] = refused(lambda: b.retry_parent(old, root), "PRICE77_RETRY_WAIT_GENUINE_A_ONLY_PARENT")
        board, parent, rows = proof(root, old)
        full = b.retry_parent(old, root)
        assert full["wait_ref"] == b.fingerprint(board / "WAIT.json")
        for row in rows:
            place = full["attempt"] / "buckets" / f"bucket_{row['bucket']:02d}"
            assert b.read_new_window(row, old["buckets"][str(row["bucket"])], place).is_file()
        results["private_parent_and_copies_read_back"] = True
        write(board / "WAIT.json", {**parent, "native_exit": 2})
        results["failed_retry"] = refused(lambda: b.retry_parent(old, root), "PRICE77_B_RETRY_PARENT_OR_WINDOW_HANDOFF_NOT_BOUND")
        write(board / "WAIT.json", parent)
        wrong = deepcopy(old)
        wrong["same_inode"]["inode"] += 1
        results["inode_mismatch"] = refused(lambda: b.retry_parent(wrong, root), "PRICE77_B_RETRY_PARENT_OR_WINDOW_HANDOFF_NOT_BOUND")
        selected = rows[0]
        place = full["attempt"] / "buckets/bucket_28"
        tampered = deepcopy(selected)
        tampered["files"][0]["new"]["sha256"] = "0" * 64
        results["wrong_copied_hash"] = refused(lambda: b.read_new_window(tampered, old["buckets"]["28"], place),
                                               "PRICE77_B_WINDOW_COPY_NOT_EQUAL_TO_FIRST_BYTES")
        child = board / "bucket_28/BODY_OPEN_AUDIT.json"
        counts, _ = b.document(child)
        for unsupported in ("D74_body_opens", "raw_vendor_body_opens"):
            write(child, {**counts, unsupported: 1})
            results[unsupported] = refused(lambda: b.retry_bucket(28, full, old),
                                            "PRICE77_B_RETRY_CHILD_NOT_REAL_ZERO_WAIT_OR_EXACT_READONLY_CACHE")
        write(child, {**counts, "cached_window_open_count": 2})
        results["duplicate_window_open"] = refused(lambda: b.retry_bucket(28, full, old),
                                                   "PRICE77_B_RETRY_CHILD_NOT_REAL_ZERO_WAIT_OR_EXACT_READONLY_CACHE")
        write(child, counts)
        try:
            b.retry_bucket(28, full, old)
        except FileNotFoundError as exc:
            assert Path(exc.filename).name == "bucket_commit.json"
            results["genuine_gate_reaches_product_check_in_fixture"] = True
        else:
            raise AssertionError("fixture has no native product")
    code, _ = b.original_oracle_code()
    write(output, {"status": "PRIVATE_FIXTURE_GATE_REGRESSION_AND_ORIGINAL_CHECKER_COMPILE_PASS",
                   "test_only_results": results, "production_writes": 0, "opened_production_lock": False,
                   "formula_calls": 0, "source_checker": code})
    print(str(output))


if __name__ == "__main__":
    main()
