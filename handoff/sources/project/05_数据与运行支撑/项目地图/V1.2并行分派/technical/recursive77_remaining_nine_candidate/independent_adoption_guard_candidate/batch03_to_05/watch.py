"""Monitor PRICE77 original A/B/parent/release and successor receipts without dispatching work."""
import argparse
import json
import os
import subprocess
import sys
from tempfile import mkdtemp
from pathlib import Path
import time

from phase_chain import ADOPT_DIR, HERE, WAVE, admission_presence, native, need, now, read, terminal_presence


def save(path, body):
    with path.open("x", encoding="utf-8") as out:
        json.dump(body, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())


def missing_close(batch):
    paths, pending = terminal_presence(batch)
    if pending and paths["parent"].is_file():
        _, parent = read(paths["parent"])
        # A failed producer has no successful release; allow only the read-only failure receipt reader.
        if parent["source"] == "ACTUAL_PARENT_WAIT" and not native.zero(parent["native_exit"]):
            return []
    return pending


def poll(meta, handle, cutoff, trace):
    last = None
    while True:
        pending = handle()
        if pending != last:
            point = {"stage": meta, "observed_at": now(), "missing": pending}
            print(f"{point['observed_at']} {meta} {pending}", flush=True)
            trace.append(point)
            last = pending
        if not pending:
            return True
        interval = cutoff - time.monotonic()
        if interval <= 0:
            return False
        time.sleep(min(18, interval))


def step(home, label, *args):
    cmd = [sys.executable, "-B", str(HERE / "phase_chain.py"), *args]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        launch = {"pid": process.pid, "parent": os.getpid(), "argv": cmd, "at": now()}
        save(home / f"{label}_LAUNCH.json", launch)
        out, err = process.communicate(timeout=45)
        result = {"source": "OWN_SUBPROCESS_WAIT", "pid": process.pid, "parent": os.getpid(), "exit": process.returncode,
                  "at": now(), "result": json.loads(out), "stderr": err}
    save(home / f"{label}_WAIT.json", result)
    print(f"{result['at']} {label}: exit={result['exit']} {result['result']['status']}", flush=True)
    return result


def watch(cap):
    path = Path(mkdtemp(prefix="actual-last-three-batches-", dir=HERE))
    stop = time.monotonic() + cap
    print(f"observer_pid={os.getpid()} output={path}", flush=True)
    trace, proof = [], {}
    result = 0
    for x, batch in enumerate(WAVE):
        actual_close = f"{batch}_CLOSE"
        if not poll(actual_close, lambda: missing_close(batch), stop, trace):
            result = 75
            break
        native_result = step(path, actual_close, "closed", batch)
        proof[actual_close] = native_result["result"]["status"]
        if native_result["exit"]:
            result = native_result["exit"]
            break
        if x + 1 == len(WAVE):
            break
        following = WAVE[x + 1]
        admission = f"{following}_ACTUAL_ADMISSION"
        if not poll(admission, lambda: admission_presence(following), stop, trace):
            result = 75
            break
        next_result = step(path, admission, "handoff", batch, following)
        proof[admission] = next_result["result"]["status"]
        if next_result["exit"]:
            result = next_result["exit"]
            break
    if result == 0 and poll("ORIGINAL_64_FORMAL", lambda: [] if (ADOPT_DIR / "FINAL_READBACK.json").is_file()
                             else ["original_formal_readback"], stop, trace):
        outcome = step(path, "ORIGINAL_64_FORMAL", "formal")
        proof["ORIGINAL_64_FORMAL"] = outcome["result"]["status"]
        result = outcome["exit"]
    elif result == 0:
        result = 75
    save(path / "RECEIPT_TRANSITIONS.json", trace)
    save(path / "SUMMARY.json", {"source": "INDEPENDENT_READ_ONLY_OBSERVER", "actual_code": result,
                                 "stages": proof, "production_lock_opened": False, "producer_body_reads": 0,
                                 "production_written": False, "formal_credit_by_this_observer": 0})
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-seconds", type=int, default=4500)
    argument = parser.parse_args()
    need(5 <= argument.max_seconds <= 7200, "PRICE77_CHAIN_BOUNDED_OBSERVATION_REQUIRED")
    raise SystemExit(watch(argument.max_seconds))
