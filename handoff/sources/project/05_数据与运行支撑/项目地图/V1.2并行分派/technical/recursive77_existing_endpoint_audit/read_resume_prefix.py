"""Read verified committed outputs from the two original PRICE77 recovery windows."""

import argparse
import ast
from collections import Counter
from datetime import datetime, timezone
import gzip
from hashlib import sha256
from io import BytesIO
import json
import os
import re
from tempfile import NamedTemporaryFile
import time

from verify_resumed_bucket import HERE, PLAN, PRODUCER, read, require


BOARD = HERE / "original_resume_dispatch"
PATTERN = re.compile(r"^C98_NATIVE_COMMITTED (\d+) (\{.*\}) STC [A-Z_]+$")
BUCKETS = {5: 35, 6: 34}


def hash_bytes(raw):
    return {"bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def check_native(path, native, plan, catalogue, expected_keys, advertised):
    require(path.resolve() == path and path.is_file(), f"PRICE77_NONCANONICAL_MEMBER:{native}")
    raw = path.read_bytes()
    membership = set()
    states = Counter()
    axis = plan["date_axis"]
    with gzip.open(BytesIO(raw), "rt") as stream:
        for line in stream:
            row = json.loads(line)
            key = row["source_id"], row["component_id"]
            spec = catalogue[key[0]]
            require(key not in membership and key in expected_keys and row["native_security_id"] == native
                    and row["security_id"] == f"SHARADAR:{native}" and row["origin"] == "REAL"
                    and row["observation_endpoint"] == row["period_id"] == axis["observation"]
                    and row["signal_available_at"] == axis["signal_at"]
                    and row["actual_published_at"] is row["actual_available_at"] is None
                    and row["seed_identity"]["seed_date"] == spec["prefix_seed_date"]
                    and row["prefix_bars"] == spec["prefix_sessions"]
                    and all(row[field] == spec[field] for field in ("source_version", "project_version", "parameters", "route_id")),
                    f"PRICE77_STRUCTURAL_MEMBER_DRIFT:{native}:{key}")
            membership.add(key)
            states[row["status"]] += 1
    require(membership == expected_keys and dict(states) == advertised and path.read_bytes() == raw,
            f"PRICE77_MEMBER_COUNT_OR_INTEGRITY_DRIFT:{native}")
    return {"native": native, "path": str(path), "state_counts": dict(states), **hash_bytes(raw)}


def observe():
    plan = read(PLAN)
    catalogue = {row["source_id"]: row for row in plan["sources"]}
    expected = {(source, part) for source, row in catalogue.items() for part in row["components"]}
    require((len(catalogue), len(expected)) == (77, 107), "PRICE77_WRONG_FROZEN_SOURCE_OR_COMPONENT_COUNT")
    lease = read(BOARD / "LEASE.json")
    snapshots = {}
    for number, target in BUCKETS.items():
        label = f"bucket_{number:02d}"
        source = PRODUCER / "buckets" / label / "checkpoint_recovery"
        owner = BOARD / label
        launch = read(owner / "LAUNCH.json")
        allowed = {item["native"] for row in plan["buckets"] if row["bucket"] == number for item in row["targets"]}
        require(len(allowed) == target and read(source / "started.json")["pid"] == launch["pid"],
                f"PRICE77_TARGET_OR_ORIGINAL_PRODUCER_DRIFT:{label}")
        lines = (owner / "native.log").read_bytes().splitlines(keepends=True)
        claimed = {}
        for line in lines:
            if not line.startswith(b"C98_NATIVE_COMMITTED ") or not line.endswith(b"\n"):
                continue
            match = PATTERN.fullmatch(line.decode().rstrip("\n"))
            require(match is not None, f"PRICE77_UNRECOGNIZED_NATIVE_COMMIT_LOG:{label}")
            native, states = match.groups()
            native = int(native)
            require(native in allowed and native not in claimed, f"PRICE77_UNKNOWN_OR_DUPLICATE_NATIVE:{native}")
            claimed[native] = ast.literal_eval(states)
        entries = [check_native(source / f"{native}.jsonl.gz", native, plan, catalogue, expected, states)
                   for native, states in claimed.items()]
        terminal_file = owner / "WAIT.json"
        terminal = None
        if terminal_file.is_file() and terminal_file.stat().st_size:
            terminal = read(terminal_file)
            require(terminal["source"] == "OWN_SUBPROCESS_WAIT" and terminal["pid"] == launch["pid"]
                    and type(terminal["native_exit"]) is int, f"PRICE77_WRONG_NATIVE_WAIT:{label}")
            if terminal["native_exit"] == 0:
                require(set(claimed) == allowed, f"PRICE77_SUCCESS_WITH_INCOMPLETE_BUCKET:{label}")
        snapshots[label] = {
            "pid": launch["pid"], "verified_securities": len(entries), "target_securities": target,
            "structure_keys": len(expected) * len(entries), "actual_compute_wait": terminal,
            "independent_B_available": (owner / "INDEPENDENT_REVIEW.json").is_file(), "entries": entries,
        }
    return {"status": "PRICE77_ORIGINAL_RECOVERY_OUTPUTS_STRUCTURAL_READBACK", "fixed_endpoint": plan["date_axis"]["observation"],
            "original_parent": lease["parent_pid"], "buckets": snapshots, "formal_credit": 0}


def save(result):
    fingerprint = sha256(json.dumps(result, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]
    path = BOARD / f"MODERATOR_VERIFIED_PREFIX_{fingerprint}.json"
    if not path.is_file():
        with NamedTemporaryFile("w", dir=BOARD, encoding="utf-8") as stream:
            json.dump(result | {"at": datetime.now(timezone.utc).isoformat()}, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(stream.name, path)
            except FileExistsError:
                pass
    stored = read(path)
    require({key: stored[key] for key in result} == result, "PRICE77_WRITTEN_PREFIX_READBACK_DIFFERS")
    return {"path": str(path), **hash_bytes(path.read_bytes())}


def wait_for_compute(seconds):
    deadline = time.monotonic() + seconds
    owners = [BOARD / f"bucket_{number:02d}" for number in BUCKETS]
    while True:
        exits = [owner / "WAIT.json" for owner in owners]
        completed = [read(path) for path in exits if path.is_file() and path.stat().st_size]
        require(all(type(row["native_exit"]) is int and row["native_exit"] == 0 for row in completed),
                "PRICE77_ACTUAL_COMPUTE_FAILURE_PRESERVED")
        if len(completed) == len(exits):
            return True
        wait = deadline - time.monotonic()
        if wait <= 0:
            return False
        time.sleep(min(5, wait))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-complete", action="store_true")
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    require(args.wait_seconds >= 0 and (not args.wait_seconds or args.require_complete), "WAIT_REQUIRES_COMPLETE_MODE")
    if args.require_complete and not wait_for_compute(args.wait_seconds):
        print(json.dumps({"status": "WAIT_FOR_BOTH_ORIGINAL_COMPUTE_WAITS"}))
        raise SystemExit(75)
    result = observe()
    if args.require_complete:
        require(all(row["actual_compute_wait"] is not None and row["actual_compute_wait"]["native_exit"] == 0
                    for row in result["buckets"].values()),
                "PRICE77_ACTUAL_COMPUTE_FAILURE_PRESERVED")
    path = save(result)
    print(json.dumps({"evidence": path, "buckets": {key: {field: row[field] for field in
          ("verified_securities", "target_securities", "structure_keys", "independent_B_available")}
          for key, row in result["buckets"].items()}}, ensure_ascii=False))
