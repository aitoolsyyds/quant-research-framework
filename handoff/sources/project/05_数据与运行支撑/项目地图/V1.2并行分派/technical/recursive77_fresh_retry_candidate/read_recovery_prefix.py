"""Verify committed fixed-endpoint outputs while the original 28/31 children run."""

import ast
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "recursive77_existing_endpoint_audit"))
from read_resume_prefix import PATTERN, check_native, hash_bytes, read, require
from verify_resumed_bucket import PLAN
sys.path.pop(0)

BOARD = HERE / "fresh-002/controller_launch"
BUCKETS = {28: 34, 31: 43}


def pinned(path, reference):
    require(path.resolve() == path and reference["path"] == str(path)
            and hash_bytes(path.read_bytes()) == {key: reference[key] for key in ("bytes", "sha256")},
            f"PRICE77_INPUT_PIN_DIFFERS:{path}")


def committed(log, allowed):
    claimed = {}
    for line in log.read_bytes().splitlines(keepends=True):
        if not line.startswith(b"C98_NATIVE_COMMITTED ") or not line.endswith(b"\n"):
            continue
        match = PATTERN.fullmatch(line.decode().rstrip("\n"))
        require(match is not None, f"PRICE77_UNRECOGNIZED_COMMIT:{log}")
        native = int(match[1])
        require(native in allowed and native not in claimed, f"PRICE77_UNEXPECTED_OR_REPEAT_NATIVE:{native}")
        claimed[native] = ast.literal_eval(match[2])
    return claimed


def prefix():
    lease = read(BOARD / "LEASE.json")
    stage_path = HERE / "STAGING.json"
    pinned(stage_path, lease["stage"])
    pinned(HERE / "CONTROLLER_ORDER.json", lease["order"])
    handoff_path = BOARD / "WINDOW_HANDOFF.json"
    pinned(handoff_path, lease["window_handoff"])
    stage = read(stage_path)
    handoff = read(handoff_path)
    lock = Path(lease["same_inode"]["path"]).stat()
    require((lock.st_dev, lock.st_ino) == (lease["same_inode"]["device"], lease["same_inode"]["inode"])
            and stage["scope"] == handoff["scope"], "PRICE77_LEASE_OR_SCOPE_DIFFERS")
    plan = read(PLAN)
    catalogue = {row["source_id"]: row for row in plan["sources"]}
    expected = {(source, part) for source, row in catalogue.items() for part in row["components"]}
    require((len(catalogue), len(expected)) == (77, 107), "PRICE77_FROZEN_COMPONENT_SCOPE_DIFFERS")
    snapshots = {}
    for number, target in BUCKETS.items():
        label = f"bucket_{number:02d}"
        native_home = BOARD.parent / "buckets" / label
        source = native_home / "checkpoint_recovery"
        owner = BOARD / label
        launch = read(owner / "LAUNCH.json")
        planned = next(row for row in plan["buckets"] if row["bucket"] == number)
        allowed = {item["native"] for item in planned["targets"]}
        staged = next(row for row in stage["frozen_bucket_rows"] if row["bucket"] == number)
        started = read(source / "started.json")
        require(len(allowed) == target == staged["target_natives"]
                and staged["keys"] == planned["expected_keys"] == target * len(expected)
                and launch["parent_pid"] == lease["pid"] and launch["pid"] == started["pid"]
                and launch["source"] == "ACTUAL_CHILD_LAUNCH" and started["resume"] is True
                and started["release"] == stage["original"]["old_order"]["sha256"],
                f"PRICE77_FROZEN_TARGET_OR_PRODUCER_DIFFERS:{label}")
        cache = next(row["files"] for row in handoff["rows"] if row["bucket"] == number)
        require(len(cache) == 6 and len({item["name"] for item in cache}) == 6,
                f"PRICE77_CACHED_WINDOW_FILES_INCOMPLETE:{label}")
        for item in cache:
            pinned(native_home / "run1" / item["name"], item["new"])
            require(all(item["old"][key] == item["new"][key] for key in ("bytes", "sha256")),
                    f"PRICE77_CACHED_WINDOW_DIFFERS_FROM_ORIGINAL:{label}")
        claimed = committed(owner / "native.log", allowed)
        entries = [check_native(source / f"{native}.jsonl.gz", native, plan, catalogue, expected, states)
                   for native, states in claimed.items()]
        wait_path = owner / "WAIT.json"
        terminal = read(wait_path) if wait_path.is_file() and wait_path.stat().st_size else None
        if terminal is not None:
            require(terminal["source"] == "OWN_SUBPROCESS_WAIT" and terminal["pid"] == launch["pid"]
                    and type(terminal["native_exit"]) is int
                    and (terminal["native_exit"] != 0 or set(claimed) == allowed),
                    f"PRICE77_ACTUAL_CHILD_WAIT_OR_COMPLETION_DIFFERS:{label}")
        snapshots[label] = {"pid": launch["pid"], "target_securities": target,
                            "verified_securities": len(entries), "structure_keys": len(expected) * len(entries),
                            "actual_child_wait": terminal, "entries": entries}
    return {"status": "PRICE77_FRESH002_COMMITTED_OUTPUTS_STRUCTURE_READBACK", "formal_credit": 0,
            "fixed_endpoint": plan["date_axis"]["observation"], "window_handoff": lease["window_handoff"],
            "same_inode": lease["same_inode"], "actual_parent_pid": lease["pid"], "buckets": snapshots}


if __name__ == "__main__":
    import json
    print(json.dumps(prefix(), ensure_ascii=False, indent=2))
