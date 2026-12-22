"""Gate the mapped44/2010 198060 reporting row on its own actual cold-run readback."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path


HOME = Path(__file__).resolve().parent.parent
PROJECT = HOME.parents[5]
OUTPUT = PROJECT / ("因子研究与量化选股/Goal接手推进_2026-12-03/technical44_preparation/runs/198060")
PYTHON = PROJECT / ".venv-qlib/bin/python"
KEY = (198060, "2010")
SCOPE = "tech265.44.2010/198060"
DATE_SHA = "62c47e0b6144e5c747fc9f1fd149e812924e375cf4890fa632e56902074742a5"
PREFLIGHT_SHA = "51478ad334991dfa9740476ef5d1a28025f24aef455090e004692bcc0c620760"
ENTRY_SHA = "881a7fb760437ff7cb080b95ee51439927f0992eeb73fb0f4e9d820e8ed03b75"
OLD, KEYS = 46768, 79632
PHASES = {"A-001": (12, 49), "A-002": (12, 61), "A-003": (2, 63), "B-001": (0, 63)}


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def load(path, expected=None):
    need(path.resolve() == path, "NONCANONICAL_198060_RECEIPT:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(expected is None or ref == expected, "198060_RECEIPT_PIN_DRIFT:" + path.name)
    return ref, json.loads(raw)


def zero(value):
    return type(value) is int and value == 0


def wait_success(wait, role, pid):
    return (wait["source"] == role and zero(wait["native_exit"]) and type(pid) is int and pid > 1 and wait["pid"] == pid)


def phase(home, row, name, result, parent):
    prefix = home / "attempt-001"
    mode = "check" if name == "B-001" else "compute"
    directory = prefix / "native" / name
    _, launch = load(directory / f"{mode}.launch.json", row["launch"])
    _, wait = load(directory / f"{mode}.exit.json", row["wait"])
    _, report = load(prefix / f"{name}.json", row["report"])
    pid = launch["pid"]
    need(row["phase"] == report["phase"] == name and row["mode"] == report["mode"] == mode
         and report["scope"] == SCOPE and report["parent"] == parent and report["pid"] == pid
         and wait_success(wait, "OWN_SUBPROCESS_WAIT", pid) and wait["reason"] is None
         and launch["identity"] == wait["identity"] and launch["identity"][0] == pid
         and launch["argv"] == [str(PYTHON), "-I", "-B", "-u", str(prefix / "recover.py"), mode, name]
         and launch["shared_lock"] == result["shared_lock"]["path"] and launch["lock_fd_inherited"] is True
         and launch["rss_cap"] == 1 << 30 and zero(report["formal_credit"]), "198060_ACTUAL_PHASE_REJECTED:" + name)
    body = report["result"]
    published, blocks = PHASES[name]
    if mode == "compute":
        need(type(body["published"]) is int and body["published"] == published and body["keys"] == 1264 * blocks
             and body["complete"] is (blocks == 63) and body["opens"] == [], "198060_FROZEN_A_RANGE_OR_OPENS:" + name)
        if blocks == 63:
            need(body["ready"] == result["ready"] and body["resumed"] == 61, "198060_LAST_A_READY_DRIFT")
    else:
        counts = {"structure": {"mode": "full", "checked": KEYS, "expected": KEYS, "differences": 0},
                  "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}}
        need(body["ready"] == result["ready"] and body["counts"] == counts and zero(body["frozen_b_samples"])
             and zero(body["formal_credit"]) and all(type(v) is int for r in body["counts"].values()
                                                      for k, v in r.items() if k != "mode"), "198060_ORIGINAL_B_CONTRACT_REJECTED")
    return pid


def actual_readback(home, output):
    board, prefix = home / "moderator_follow", home / "attempt-001"
    info, final = load(board / "READBACK.json")
    wait_ref, wait = load(board / "WAIT.json", final["parent_wait"])
    launch_ref, launch = load(board / "LAUNCH.json", wait["launch"])
    ref, result = load(prefix / "RESULT.json", final["receipt"])
    need(final["status"] == "198060_ACTUAL_COLD_CONTINUATION_INDEPENDENT_READBACK" and final["frozen_keys"] == KEYS
         and final["previous_keys_retained"] == OLD and final["new_keys"] == KEYS - OLD
         and zero(final["fixed_numeric_samples"]) and zero(final["formal_credit"])
         and wait_success(wait, "ACTUAL_PARENT_WAIT", launch["pid"]) and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and final["predecessor"] == launch["binding"] and result["shared_lock"] == launch["binding"]["lock"],
         "198060_ACTUAL_FOLLOW_READBACK_OR_PARENT_WAIT_REJECTED")
    _, stdout = load(board / "native.stdout", wait["stdout"])
    stderr = board / "native.stderr"
    raw = stderr.read_bytes()
    need(stderr.resolve() == stderr and wait["stderr"] == {"path": str(stderr), "bytes": len(raw),
                                                           "sha256": sha256(raw).hexdigest()}
         and stdout == ref and wait["launch"] == launch_ref, "198060_ACTUAL_PARENT_STDOUT_OR_STDERR_DRIFT")
    _, slot = load(home / "COORDINATOR_SLOT.json", launch["slot"])
    _, dispatch = load(prefix / "DISPATCH.json", result["dispatch"])
    start, launched, acquired, waited, finalized, end = [datetime.fromisoformat(v) for v in
        (slot["start_at"], launch["at"], dispatch["at"], wait["at"], final["at"], slot["end_at"])]
    for source in (home / "managed.py", home / "recover.py", prefix / "recover.py"):
        pinned = dispatch["worker"] if source.parent == prefix else next((r for r in slot["candidate_code"] if r["path"] == str(source)), {})
        raw_code = source.read_bytes()
        need(source.resolve() == source and pinned == {"path": str(source), "bytes": len(raw_code),
                                                       "sha256": sha256(raw_code).hexdigest()}, "198060_EXECUTABLE_SHA_DRIFT:" + str(source))
    need(launch["command"] == [str(PYTHON), "-I", "-B", "-u", str(home / "managed.py"), "dispatch",
                               "--slot-sha256", launch["slot"]["sha256"]]
         and any(r["path"] == str(home / "managed.py") and r["sha256"] == ENTRY_SHA for r in slot["candidate_code"])
         and slot["scope"] == SCOPE and slot["native"] == KEY[0] and slot["attempt"] == str(prefix)
         and slot["shared_lock"] == result["shared_lock"] and slot["old_output"] == str(output)
         and dispatch["source"] == "ORIGINAL_COORDINATOR_LEASE_AND_PHASE_SUPERVISION"
         and dispatch["pid"] == wait["pid"] and dispatch["slot"] == launch["slot"]
         and dispatch["shared_lock"] == result["shared_lock"] and dispatch["first_prefix_blocks"] == 37
         and slot["phase_stops"] == {"A-001": [37, 49], "A-002": [49, 61], "A-003": [61, 63], "B-001": [63, 63]}
         and start <= launched <= acquired <= waited <= finalized and acquired < end,
         "198060_ACTUAL_SIGNED_ENTRY_SCOPE_REJECTED")
    _, frozen = load(home / "PREFLIGHT.json", slot["preflight"])
    _, product = load(output / "READY.json", result["ready"])
    inner_ref, = product["natives"]
    _, inner = load(output / "198060/READY.json", inner_ref)
    need(slot["preflight"]["sha256"] == PREFLIGHT_SHA and frozen["scope"] == SCOPE
         and product["keys"] == inner["keys"] == result["total_keys"] == KEYS
         and product["binding"] == inner["binding"] == frozen["native_binding"]
         and product["effects"] is False and product["states"] == inner["states"]
         and len(inner["blocks"]) == 63 and product["binding"]["scope"] == [KEY[0]]
         and result["scope"] == SCOPE and result["status"] == "RECOVERED_198060_RETAINED_37_AND_ORIGINAL_B_PASSED"
         and result["old_blocks"] == 37 and result["new_blocks"] == 26 and zero(result["frozen_b_samples"])
         and zero(result["formal_credit"]) and result["descriptor_closed"] is True, "198060_FINAL_NATIVE_READY_CONTRACT_REJECTED")
    previous = {Path(r["path"]).parent.name: r for r in frozen["old_ancestor_refs"] if r["path"].endswith("/COMMIT.json")}
    need(len(previous) == 37 and inner["blocks"][:37] == [previous[f"block_{off:03}"] for off in frozen["old_blocks"]],
         "198060_B_DOES_NOT_RETAIN_THE_ORIGINAL_37_COMMITS")
    phases = result["native_phases"]
    need([row["phase"] for row in phases] == list(PHASES), "198060_EXACT_FOUR_PHASES_REQUIRED")
    pids = [phase(home, row, name, result, wait["pid"]) for row, name in zip(phases, PHASES, strict=True)]
    need(len(set(pids + [wait["pid"]])) == 5, "198060_REPEATED_NATIVE_PHASE_PID")
    return {"ready": result["ready"], "formal_credit": 0, "check_proof": {"pid": pids[-1],
            "launch": phases[-1]["launch"], "exit": phases[-1]["wait"], "readback": phases[-1]["report"],
            "cold_follow_readback": info, "parent_wait": wait_ref, "native_result": ref,
            "native_phases": phases, "owner": str(prefix)}}


def apply_198060(selected, home=HOME, output=OUTPUT):
    """Mutate only the selected reporting copy; preserve existing independent acceptance."""
    members = selected.get(KEY, [])
    original = [(i, r) for i, r in enumerate(members)
                if r["group"] == "mapped44_2010" and r["output"] == str(output)]
    if not original:
        return {"status": "WAITING_FOR_MAPPED_198060_INVENTORY", "credited_keys": 0}
    need(len(original) == 1, "198060_DUPLICATE_CANONICAL_OWNER_ROW")
    index, row = original[0]
    prior_checks = [r for r in members if r.get("complete_checked") and not r["issues"]]
    if not (home / "moderator_follow/READBACK.json").is_file():
        return {"status": "WAITING_FOR_ACTUAL_198060_FOLLOW_READBACK", "credited_keys": 0}
    try:
        result = actual_readback(home, output)
        need(row["group"] == "mapped44_2010" and (row["native"], row["year"]) == KEY and row["namespace"] == 1
             and row["target_keys"] == KEYS and row["observation_dates_sha256"] == DATE_SHA and not row["issues"],
             "198060_CANONICAL_FROZEN_INVENTORY_REJECTED")
        if not row.get("complete_READY"):
            return {"status": "WAITING_FOR_NEXT_198060_INVENTORY_SNAPSHOT", "credited_keys": 0}
        need(row["ready"] == result["ready"] and row["committed_keys"] == KEYS and row["blocks"] == 63,
             "198060_CURRENT_INVENTORY_READY_DRIFT")
    except (KeyError, IndexError, OSError, TypeError, ValueError) as error:
        return {"status": "REFUSED_198060_PRESERVE_EXISTING_COVERAGE", "reason": str(error), "credited_keys": 0}
    if not prior_checks:
        members[index] = row | {"complete_checked": True, "checked_keys": KEYS, "unchecked_commit_keys": 0,
                                "samples": 0, "check_proof": result["check_proof"]}
    return {"status": "198060_OWN_COLD_READBACK_VERIFIED", "computed_delta_keys": 0,
            "credited_keys": 0 if prior_checks else KEYS, "frozen_samples": 0,
            "formal_credit": 0, "readback": result["check_proof"]["cold_follow_readback"]}
