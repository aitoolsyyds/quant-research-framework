"""Issue the next exact 032–040 Cross26 segment after month 29 really closes."""

from datetime import datetime, timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PRIOR = LANES / "monthly/retained_29_2012_managed_candidate/controller_after_wave28_001"
SOURCE = LANES / "fiscal/wave27_next_frozen_candidate/managed_candidate/moderator_follow/controller_fiscal_to_cross.py"
SOURCE_SHA = "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e"
if sha256(SOURCE.read_bytes()).hexdigest() != SOURCE_SHA:
    raise ValueError("Controller evidence utility changed")
spec = spec_from_file_location("_cross_month29_controller_evidence", SOURCE)
support = module_from_spec(spec)
spec.loader.exec_module(support)
need, now, read, pin, seal, invoke = support.require, support.now, support.read, support.pin, support.seal, support.invoke
AUDIT = HERE / "controller_after_actual_month29_001"
ENTRY = HERE / "managed.py"
SLOT = HERE / "SLOT-attempt-001.json"
SCOPE, SEGMENT = "cross26.00.2017", "032_040"


def released(name, digest):
    artifact = HERE / name
    release = pin(artifact)
    need(artifact.name == name and release["sha256"] == digest, "Exact Cross release changed")
    body = read(artifact)
    groups = [body[key] for key in ("files", "members", "paths", "sources") if isinstance(body.get(key), dict)]
    need(len(groups) == 1, "Managed source manifest must expose one file map")
    for item in groups[0].values():
        path = Path(item["path"])
        need(path.is_relative_to(LANES) and path.resolve() == path and pin(path) == item,
             "Cross released file changed: " + str(path))
    return release


def actual_month(parent):
    waiting_for = PRIOR / "RESULT.json"
    identity = support.watcher_identity(parent)
    deadline = time.monotonic() + 21600
    while not waiting_for.is_file():
        need(not (PRIOR / "FAILURE.json").is_file(), "Month29 stopped. Read its actual attempts.")
        need(bool(identity) and support.watcher_identity(parent) == identity, "Month29 owner stopped")
        need(time.monotonic() < deadline, "Month29 owner remains active")
        time.sleep(10)
    month = read(waiting_for)
    need(month["status"] == "MONTH29_2012_ACTUAL_RECOVERED_CANDIDATE_READ_BACK"
         and month["formal_credit"] == 0 and month["same_inode_release"] == pin(PRIOR / "SAME_INODE_RELEASE.json"),
         "Month29 actual completion or release differs")
    monthly = read(PRIOR / "SAME_INODE_RELEASE.json")
    need(monthly["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and monthly["acquired"] is monthly["closed"] is True and monthly["lock"]["inode"] == 103179891,
         "Month29 exact production inode has no observed closed release")
    return month


def run(name, digest, source, previous_pid):
    month = actual_month(previous_pid)
    need(released(name, digest) == source, "Cross files changed while waiting")
    offer = invoke(AUDIT, "01-current-stage", ENTRY, "preflight")
    need(offer["status"] == "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR"
         and offer["coordinator_supplies"] == ["start_at", "end_at"], "Unsigned Cross stage is not ready")
    fields = offer["slot_fields"]
    exact = fields["exact_segment"]
    predecessor = fields["predecessors"]
    need(fields["scope"] == SCOPE and fields["segment"] == SEGMENT and fields["issuer_chat"] == support.CONTROLLER
         and fields["formal_credit"] == 0 and (exact["keys"], exact["fixed_HELD_samples"]) == (16224, 13)
         and predecessor["refs"]["same_inode_release"] == month["same_inode_release"]
         and predecessor["formal_at"] == month["at"] and not SLOT.exists(),
         "Cross032_040 slot does not bind the latest Month29 receipt")
    start = now()
    need(datetime.fromisoformat(predecessor["formal_at"]) <= start, "Latest Cross predecessor time has not arrived")
    slot = seal(SLOT, fields | {"start_at": start.isoformat(), "end_at": (start + timedelta(minutes=25)).isoformat()})
    invoke(AUDIT, "02-native-dispatch", ENTRY, "dispatch", slot["sha256"])
    managed = invoke(AUDIT, "03-native-close", ENTRY, "read-and-close", slot["sha256"])
    checked = invoke(AUDIT, "04-independent-original-readback", HERE / "terminal_readback.py")
    need(managed["status"] == "ACTUAL_CROSS26_2017_00_032_040_PARENT_AND_AB_SAME_INODE_CLOSED"
         and checked["status"] == "CROSS032_040_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and checked["structure_keys"] == managed["keys"] == 16224
         and checked["fixed_HELD_samples"] == managed["fixed_HELD_samples"] == 13
         and checked["terminal"] == managed["native_terminal_readback"]
         and checked["same_inode_release"] == managed["same_inode_release"]
         and checked["month29_release"] == month["same_inode_release"]
         and checked["formal_bucket_credit"] == managed["formal_credit"] == 0,
         "Actual Cross032_040 original A/B or released inode did not reproduce")
    return seal(AUDIT / "RESULT.json", {"status": "CROSS032_040_ACTUAL_ORIGINAL_A_B_AND_RELEASE_PROVED",
                "at": now().isoformat(), "scope": SCOPE, "segment": SEGMENT,
                "keys": 16224, "fixed_HELD_samples": 13, "formal_bucket_credit": 0,
                "terminal": checked["terminal"], "same_inode_release": checked["same_inode_release"],
                "month29_release": checked["month29_release"]})


def main():
    need(len(sys.argv) == 4 and sys.argv[1] in ("verify", "run"), "Use verify/run with release filename and SHA")
    action, name, digest = sys.argv[1:]
    release = released(name, digest)
    if action == "verify":
        print(json.dumps(release, ensure_ascii=False))
        return 0
    need(os.environ.get("CODEX_THREAD_ID") == support.CONTROLLER, "Original coordinator only")
    previous_pid = read(PRIOR / "START.json")["pid"]
    AUDIT.mkdir()
    seal(AUDIT / "START.json", {"scope": SCOPE, "segment": SEGMENT, "at": now().isoformat(),
         "pid": os.getpid(), "prior": pin(PRIOR / "START.json"), "release": release})
    try:
        result = run(name, digest, release, previous_pid)
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        seal(AUDIT / "FAILURE.json", {"status": "PRESERVE_ACTUAL_CROSS032_040_STATE",
             "at": now().isoformat(), "reason": str(error)})
        print(str(error), file=sys.stderr)
        return 75
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
