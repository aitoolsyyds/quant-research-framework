"""Poll only original receipt path metadata until the exact terminal bundle is present."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
import time

from handoff import HERE, NINE, NEXT, PRIOR, need, terminal_presence
from guard import native, read


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, report):
    with path.open("x", encoding="utf-8") as out:
        json.dump(report, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())


def finished():
    control, pending = terminal_presence(PRIOR)
    if not pending:
        return []
    # An actual failed parent has no success release. Preserve the failure as soon as the receipt exists.
    if control["parent"].is_file():
        ref, parent = read(control["parent"])
        if parent["source"] == "ACTUAL_PARENT_WAIT" and not native.zero(parent["native_exit"]):
            return {"status": "ORIGINAL_BATCH02_ACTUAL_NONZERO_PARENT_PRESERVED", "actual_parent": ref,
                    "actual_exit": parent["native_exit"], "pending": pending, "formal_credit": 0}
    return pending


def own_wait(home, what):
    argv = [sys.executable, "-B", str(HERE / "handoff.py"), "closed"]
    with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        observed = {"pid": child.pid, "parent": os.getpid(), "argv": argv, "at": now()}
        stdout, stderr = child.communicate(timeout=40)
        out = {"source": "OWN_SUBPROCESS_WAIT", "pid": child.pid, "parent": os.getpid(), "exit": child.returncode,
               "at": now(), "result": json.loads(stdout), "stderr": stderr}
    save(home / f"{what}_LAUNCH.json", observed)
    save(home / f"{what}_WAIT.json", out)
    print(f"{what}: exit={out['exit']} {out['result']['status']}", flush=True)
    return out


def watch(seconds):
    log = Path(mkdtemp(prefix="actual-batch02-watch-", dir=HERE)).resolve()
    print(f"observer_pid={os.getpid()} output={log}", flush=True)
    cutoff = time.monotonic() + seconds
    changes = []
    while True:
        state = finished()
        if not changes or changes[-1]["state"] != state:
            changes.append({"at": now(), "state": state})
            print(f"{changes[-1]['at']} receipt metadata {state}", flush=True)
        if isinstance(state, dict) or not state or time.monotonic() >= cutoff:
            break
        time.sleep(min(18, max(0, cutoff-time.monotonic())))
    save(log / "RECEIPT_PATH_TRANSITIONS.json", changes)
    if state:
        failed = state if isinstance(state, dict) else {"status": "TERMINALS_STILL_PENDING_AT_OBSERVER_BOUND", "missing": state}
        save(log / "SUMMARY.json", failed)
        return 2 if isinstance(state, dict) else 75
    original = own_wait(log, "BATCH02_CLOSED")
    if original["exit"]:
        return original["exit"]
    next_order = NINE / "staged" / NEXT / "CONTROLLER_ORDER.json"
    next_lease = NINE / "attempts" / NEXT / "controller_launch" / "LEASE.json"
    check_by = time.monotonic() + 135
    while not (next_order.is_file() and next_lease.is_file()) and time.monotonic() < check_by:
        time.sleep(7)
    if original["result"].get("actual_next_admission_metadata"):
        result = original
    else:
        result = own_wait(log, "BATCH03_HANDOFF")
    save(log / "SUMMARY.json", {"status": result["result"]["status"], "formal_credit": 0,
                               "observed_at": now(), "native_a_b_and_release_verified": True,
                               "next_actual_lease_observed": bool(result["result"].get("actual_next_admission_metadata"))})
    return result["exit"]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--max-seconds", type=int, default=1500)
    arg = cli.parse_args()
    need(5 <= arg.max_seconds <= 5400, "PRICE77_READ_ONLY_OBSERVATION_SECONDS_BOUND")
    raise SystemExit(watch(arg.max_seconds))
