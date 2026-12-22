"""Guard the two already staged PRICE265 owners with the actual Wave20 fiscal handoff."""

import argparse
from contextlib import redirect_stdout
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys

import prepare

P, WORK, launch = prepare.P, prepare.WORK, prepare.launch
ENTRY = Path(__file__).resolve()
FISCAL = WORK.parents[1] / "fiscal/wave20"
PERIODS = ("201906", "201907")
FISCAL_SCOPE = "fiscal162." + ".".join(PERIODS)
KEYS = 778086
TOTALS = (116, 44623548)
ISSUER = "REF_REDACTED"
SLOT, RESULT = WORK / "COORDINATOR_SLOT.json", WORK / "NATIVE_RESULT.json"
PROTOCOL = WORK.with_name("wave18_next_coverage") / "run.py"
RUNTIME = {
    PROTOCOL: "67494f3d31c705f52443046f33d4b76d34062f8e7aedcb233acc3592ebb9f941",
    WORK.parent / "wave7/run_wave7.py": "5444cfca711519f3a3a3206ee779a9f629a7497e02a55a8cb0ddbc3059248416",
    WORK.parent / "wave5/run_wave5.py": "36841f8bab1cb5f26bade5f88519d2389c95092a6041d6acd22943714fcde179",
}


class Waiting(Exception):
    pass


def require(condition, code):
    if not condition:
        raise ValueError(code)


def clock(value):
    instant = datetime.fromisoformat(value)
    require(instant.utcoffset() is not None, "TIMEZONE_REQUIRED")
    return instant


def runtime():
    refs = {str(path): P.pin(path) for path in RUNTIME}
    require(all(refs[str(path)]["sha256"] == digest for path, digest in RUNTIME.items()),
            "ORIGINAL_WAVE18_RUNTIME_DRIFT")
    spec = spec_from_file_location("_wave18_native_technical_protocol", PROTOCOL)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    worker = module.worker
    require(Path(worker.__file__).resolve() == WORK.parent / "wave7/run_wave7.py"
            and Path(worker.one.__code__.co_filename).resolve() == WORK.parent / "wave5/run_wave5.py"
            and worker.one.__globals__["WORK"] == WORK and worker.one.__globals__["launch"] == launch
            and worker.append.__globals__["WORK"] == WORK, "ORIGINAL_COLD_RUNTIME_WRONG_OWNER")
    return module, refs


def fiscal_gate(protocol, folder=FISCAL, periods=PERIODS, keys=KEYS, totals=TOTALS):
    scope = "fiscal162." + ".".join(periods)
    try:
        prior = protocol.fiscal_predecessor(folder, list(periods), keys)
    except protocol.Waiting as error:
        raise Waiting(str(error)) from error

    formal_path = folder / "adoption_candidate/FORMAL_ACCEPTANCE.json"
    if not formal_path.is_file():
        raise Waiting("WAITING_FOR_FISCAL_FORMAL_RECEIPT")
    formal_ref = P.pin(formal_path)
    formal = P.read(formal_path)
    native = protocol.bounded_read(formal["actual_native_terminal"],
                                   folder / "adoption_candidate/NATIVE_TERMINAL_READBACK.json")
    release_path = Path(prior["release"]["path"])
    release = protocol.bounded_read(prior["release"], release_path)
    event = prior["formal_event"]
    progress_path = launch.CTL / "阶段进度百分比_当前.json"
    progress_ref = P.pin(progress_path)
    progress = P.read(progress_path)["FISCAL162_formal_axis_current"]
    accepted = progress["accepted_periods"]
    actual = (len(set(accepted)), progress["accepted_keys"])
    require(P.pin(progress_path) == progress_ref, "FISCAL_FORMAL_PROGRESS_MOVED_DURING_READ")
    index = launch.CTL / "自动财报162阶段验收索引_v1.json"
    require(formal["status"] == "PASS_FISCAL_" + "_".join(periods) + "_OFFICIAL"
            and formal["task"] == formal["scope"] == native["scope"] == scope
            and formal["added"] == [scope] and formal["repeat_added"] == 0
            and (formal["keys_this_pair"], formal["samples_this_pair"]) == (keys, 5832)
            and (formal["official_months"], formal["official_keys"]) == totals == actual
            and len(accepted) == actual[0] and set(periods).issubset(accepted)
            and event["accepted_keys"] == totals[1] and formal["formal_index"] == P.pin(index),
            "FISCAL_EXACT_OFFICIAL_COVERAGE_REQUIRED")
    require(native["release"] == prior["release"] and native["parent_actual_wait"] == prior["original_parent"]
            and native["production_verification"] == release["production_verification"]
            and native["parent_exit_code"] == 0
            and (native["keys"], native["fixed_samples"]) == (keys, 5832)
            and native["published_under_same_inode"] == {key: release[key] for key in ("path", "device", "inode")}
            and clock(event["at"]) <= clock(formal["at"])
            and clock(release["closed_at"]) <= clock(formal["at"]),
            "FISCAL_NATIVE_AND_FORMAL_RECEIPT_LINK_CHANGED")
    require(P.pin(formal_path) == formal_ref, "FISCAL_FORMAL_RECEIPT_MOVED_DURING_READ")
    return {"scope": scope, "periods": list(periods), "keys": keys, "fixed_samples": 5832,
            "official_periods": totals[0], "official_keys": totals[1], "original_parent": prior["original_parent"],
            "native_verification": native["production_verification"], "native_terminal": formal["actual_native_terminal"],
            "release": prior["release"], "formal": formal_ref, "formal_index": formal["formal_index"],
            "formal_event_sha256": launch.E.digest(event), "formal_at": formal["at"],
            "same_inode": native["published_under_same_inode"]}


def staged_binding():
    with redirect_stdout(StringIO()) as output:
        prepare.verify()
    receipt = json.loads(output.getvalue())
    return {"staging": receipt["staging"], "candidates": receipt["candidates"],
            "scope": receipt["scope"], "launcher": P.pin(ENTRY), "prepare": P.pin(Path(prepare.__file__)),
            "adapter": P.pin(Path(launch.__file__))}


def binding():
    protocol, runtime_refs = runtime()
    predecessor = fiscal_gate(protocol)
    return protocol, {"schema": "WAVE19_TECH265_COORDINATOR_SLOT_V1",
                      "decision": "RUN_FROZEN_195587_195971_AFTER_FISCAL201906_201907",
                      "issuer_chat": ISSUER, "candidate_order": list(launch.CANDIDATES),
                      "future_compute": staged_binding(), "fiscal": predecessor, "runtime": runtime_refs}


def authorize(expected):
    require(expected and SLOT.is_file() and SLOT.resolve() == SLOT and P.pin(SLOT)["sha256"] == expected,
            "EXACT_WAVE19_COORDINATOR_SLOT_REQUIRED")
    require(os.environ.get("CODEX_THREAD_ID") == ISSUER, "WAVE19_COORDINATOR_CHAT_REQUIRED")
    slot = P.read(SLOT)
    protocol, desired = binding()
    start, end = clock(slot["start_at"]), clock(slot["end_at"])
    require({key: val for key, val in slot.items() if key not in {"start_at", "end_at"}} == desired
            and clock(desired["fiscal"]["formal_at"]) <= start <= datetime.now(timezone.utc) < end
            and P.pin(SLOT)["sha256"] == expected, "WAVE19_SLOT_SCOPE_TIME_OR_PREREQUISITE_CHANGED")
    return protocol, slot


def run(expected):
    protocol, slot = authorize(expected)
    shared = slot["fiscal"]["same_inode"]
    if RESULT.is_file():
        result = P.read(RESULT)
        require(result["slot"] == P.pin(SLOT) and result["scope"] == P.SCOPE_ID
                and [row["native"] for row in result["completed"]] == list(launch.CANDIDATES),
                "WAVE19_EXISTING_RESULT_SLOT_MISMATCH")
        for row in result["completed"]:
            native = row["native"]
            owner = launch.configure(native)
            require(protocol.checked_candidate(native, owner, launch.check_manifest(native)) == row["readback"],
                    "WAVE19_EXISTING_RESULT_READBACK_CHANGED")
        return result

    with launch.compute_lease() as lease:
        latest_protocol, current_slot = authorize(expected)
        stats = os.fstat(lease.fileno())
        require(current_slot == slot and (stats.st_dev, stats.st_ino) == (shared["device"], shared["inode"]),
                "WAVE19_SHARED_DESCRIPTOR_OR_SLOT_CHANGED")
        worker = latest_protocol.worker
        worker.append("LOCK_ACQUIRED", **shared, pid=os.getpid(), descriptor=lease.fileno(),
                      predecessor=slot["fiscal"], slot=P.pin(SLOT))
        outcomes = []
        try:
            for native in launch.CANDIDATES:
                owner = launch.configure(native)
                manifest = launch.check_manifest(native)
                readback = latest_protocol.checked_candidate(native, owner, manifest)
                if readback is None:
                    worker.one(lease, native)
                    readback = latest_protocol.checked_candidate(native, owner, manifest)
                    require(readback is not None, "WAVE19_NATIVE_READBACK_MISSING")
                else:
                    worker.append("COMPLETED_NATIVE_REUSED", native=native, evidence=readback)
                check = P.pin(owner / "native" / f"{native}_isolated_check" / "check.exit.json")
                outcomes.append({"native": native, "readback": readback, "native_check_exit": check})
            worker.append("ALL_NATIVE_READBACKS_CONFIRMED", formal_credit_delta=0)
        finally:
            worker.append("LOCK_CLOSING")

    after = P.LOCK.stat()
    result = subprocess.run(["lsof", "-nP", "-Fp", str(P.LOCK)], text=True, capture_output=True)
    require(result.returncode in (0, 1) and not result.stderr, "WAVE19_RELEASE_OBSERVATION_FAILED")
    openers = [int(line[1:]) for line in result.stdout.splitlines() if line.startswith("p")]
    require(os.getpid() not in openers and (after.st_dev, after.st_ino) == (shared["device"], shared["inode"]),
            "WAVE19_NATIVE_LOCK_RELEASE_UNCONFIRMED")
    finished = {"status": "PASS_NATIVE_STRUCTURE_AND_ORIGINAL_CHECKS", "scope": P.SCOPE_ID, "slot": P.pin(SLOT),
                "completed": outcomes, "fiscal": slot["fiscal"], "trial_journal": P.pin(WORK / "TRIALS.jsonl"),
                "own_descriptor_closed": True, "same_inode": shared, "post_close_openers": openers,
                "original_fixed_samples": 0, "formal_credit": 0}
    P.write(RESULT, finished)
    return finished


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "slot-template", "run"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = run(args.slot_sha256)
        else:
            _, desired = binding()
            result = {"status": "FISCAL_HANDOFF_VERIFIED_NO_COMPUTE", "binding": desired,
                      "slot_path": str(SLOT), "slot_written": False, "production_lock_opened": False}
            if args.action == "slot-template":
                result = desired
    except (Waiting, BlockingIOError) as error:
        print(json.dumps({"status": "PENDING_NO_COMPUTE", "reason": str(error)}, ensure_ascii=False))
        return 75
    except (ValueError, AssertionError, KeyError, OSError) as error:
        print(json.dumps({"status": "REJECTED_OR_FAILED", "reason": str(error)}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
