"""Run the sealed historical B-only set with two low-priority independent readers."""
import concurrent.futures
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from audit44 import HERE, need, pin, load
from read_only_b_pilot import PILOTS, batch_scope


LIMIT_SECONDS = 150
RSS_CAP = 1 << 30
PRESSURE = 1
NICE = 10
LANE_COUNT = 2
STATUS_CHECK_SECONDS = 4


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    return pin(path)


def pressure():
    return int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                       timeout=3, text=True).strip())


def process(pid, fields):
    out = subprocess.run(["/bin/ps", "-p", str(pid), "-o", fields], text=True, capture_output=True, timeout=3)
    if out.returncode == 1 and not out.stdout.strip():
        return ""
    need(out.returncode == 0, "B_BATCH_PROCESS_INSPECTION_FAILED")
    return out.stdout.strip()


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=3)
        except subprocess.TimeoutExpired:
            child.kill()
    return child.wait()


def b_member(base, row, halted):
    native = row["native"]
    own = base / str(native)
    own.mkdir()
    out, err = own / "b.stdout", own / "b.stderr"
    command = ["/usr/bin/nice", "-n", str(NICE), sys.executable, "-I", "-B", str(HERE / "read_only_b_pilot.py"),
               "--sealed-batch", str(native)]
    env = os.environ | dict(OPENBLAS_NUM_THREADS="1", VECLIB_MAXIMUM_THREADS="1", MKL_NUM_THREADS="1",
                            OMP_NUM_THREADS="1", ARROW_NUM_THREADS="1", NUMEXPR_NUM_THREADS="1")
    reason, actual_peak, launch = None, 0, None
    started = time.monotonic()
    with out.open("xb") as stdout, err.open("xb") as stderr:
        child = subprocess.Popen(command, cwd=own, env=env, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL,
                                 start_new_session=True)
        try:
            identity = process(child.pid, "lstart=,nice=")
            if not identity or int(identity.split()[-1]) < NICE:
                reason = "B_BATCH_LOW_PRIORITY_NOT_VERIFIED"
            launch = save(own / "B_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": f"tech265.44.2010/{native}",
                "pid": child.pid, "parent_pid": os.getpid(), "identity": identity, "argv": command, "cwd": str(own),
                "started_at": now(), "rss_cap_bytes": RSS_CAP, "wall_cap_seconds": LIMIT_SECONDS,
                "producer_ready": row["ready"], "producer_a_waits": row["a_phases"]})
            while reason is None and child.poll() is None:
                if halted.is_set():
                    reason = "B_BATCH_COMMON_HOST_PRESSURE"
                elif time.monotonic() - started > LIMIT_SECONDS:
                    reason = "B_BATCH_READ_WALL_BUDGET"
                else:
                    observed = process(child.pid, "rss=")
                    if observed:
                        actual_peak = max(actual_peak, int(observed) * 1024)
                    if actual_peak > RSS_CAP:
                        reason = "B_BATCH_READ_RSS_BUDGET"
                if reason is None:
                    time.sleep(0.5)
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            reason = str(error)
        finally:
            code = stop(child) if reason is not None else child.wait()
    wait = save(own / "B_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "native": native,
                "native_exit": code, "at": now(), "launch": launch, "stdout": pin(out), "stderr": pin(err),
                "wall_seconds": time.monotonic() - started, "sampled_peak_rss_bytes": actual_peak, "stop_reason": reason})
    draft = {"native": native, "year": "2010", "scope": "tech265.44.2010", "keys": row["committed_keys"],
             "samples": row["frozen_b_samples"], "frozen_sample_states": row["frozen_sample_states"],
             "a_ready": row["ready"], "a_native_ready": row["native_ready"], "a_phases": row["a_phases"],
             "b_launch": launch, "b_wait": wait, "b_exit": code, "formal_credit": 0}
    if code == 0 and reason is None:
        try:
            proof, body = load(out)
            counts = body["result"]
            need(body["status"] == "PRIVATE_ORIGINAL_B_READBACK_PASSED" and body["native"] == native
                 and body["scope_ready"] == row["ready"] and body["peak_rss_bytes"] <= RSS_CAP
                 and body["formula_calls"] == body["opened_original_quote_parts"] == body["formal_credit"] == 0
                 and body["production_started"] is body["production_lock_opened"] is False
                 and counts["structure"] == {"mode": "full", "checked": draft["keys"], "expected": draft["keys"], "differences": 0}
                 and counts["numeric"] == {"mode": "prespecified_sample", "checked": draft["samples"],
                                           "expected": draft["samples"], "differences": 0}, "B_ONLY_SCOPE_OR_RESULT_DRIFT")
            record = draft | {"status": "PRIVATE_B_ONLY_ORIGINAL_WAIT_PASSED", "counts": counts, "b_readback": proof,
                              "peak_rss_bytes": max(body["peak_rss_bytes"], actual_peak)}
            return save(own / "RECEIPT.json", record), False
        except (KeyError, OSError, TypeError, ValueError) as error:
            reason = str(error)
    detail = err.read_text(errors="replace")[-2600:]
    unsafe = reason is not None or any(tag in detail for tag in ("B_PILOT_NO_ORIGINAL_QUOTE_INPUT_OR_LOCK", "B_PILOT_READ_ONLY", "B_PILOT_NO_WRITES"))
    return save(own / "REFUSAL.json", draft | {"status": "PRESERVE_FAILED_OR_REFUSED_B",
                "reason": reason, "stderr_tail": detail, "stop_lane": unsafe}), unsafe


def lane(base, queue, halted):
    base.mkdir()
    done = []
    for index, row in enumerate(queue):
        if halted.is_set():
            break
        try:
            ref, unsafe = b_member(base, row, halted)
        except (OSError, RuntimeError, ValueError) as error:
            ref = save(base / "LANE_EXCEPTION.json", {"native": row["native"], "reason": str(error), "at": now()})
            return {"records": done, "unattempted": [v["native"] for v in queue[index:]], "error": ref}
        done.append(ref)
        if unsafe:
            break
    return {"records": done, "unattempted": [v["native"] for v in queue[len(done):]]}


def run(out):
    audit_ref, members = batch_scope()
    need(pressure() == PRESSURE, "B_BATCH_HOST_PRESSURE_BEFORE_START")
    out.mkdir()
    ordered = sorted(members.values(), key=lambda r: (-r["frozen_b_samples"], r["committed_keys"], r["native"]))
    queues = [ordered[worker::LANE_COUNT] for worker in range(LANE_COUNT)]
    started = save(out / "RUN.json", {"status": "PRIVATE_READ_ONLY_TWO_LANES", "pid": os.getpid(), "at": now(),
                   "queue": [[r["native"] for r in q] for q in queues], "audit": audit_ref,
                   "production_started": False, "production_lock_opened": False, "formal_write": False})
    print(json.dumps({"pid": os.getpid(), "run": started}, ensure_ascii=False), flush=True)
    halted = threading.Event()
    with concurrent.futures.ThreadPoolExecutor(max_workers=LANE_COUNT) as workers:
        futures = [workers.submit(lane, out / f"lane-{index+1}", queue, halted) for index, queue in enumerate(queues)]
        while any(not worker.done() for worker in futures):
            try:
                if pressure() != PRESSURE:
                    halted.set()
            except (OSError, ValueError, subprocess.SubprocessError):
                halted.set()
            concurrent.futures.wait(futures, timeout=STATUS_CHECK_SECONDS)
        results = [worker.result() for worker in futures]
    receipts = [pin(f) for f in sorted(out.glob("lane-*/*/RECEIPT.json"))]
    passed = [load(Path(r["path"]))[1] for r in receipts]
    bad = [ref for r in results for ref in r["records"] if Path(ref["path"]).name == "REFUSAL.json"]
    pilot_receipts = [pin(HERE / f"READ_ONLY_B_{n}.json") for n in PILOTS]
    totals = lambda rows: {"security_years": len(rows), "keys": sum(row["keys"] for row in rows),
                           "frozen_samples": sum(row["samples"] for row in rows)}
    pilots = [{"keys": k, "samples": s} for k, s in PILOTS.values()]
    status = "PRIVATE_B_ONLY_ALL_30_PASSED" if len(passed) == 30 and not bad else "PRIVATE_B_ONLY_PARTIAL_RESULTS_PRESERVED"
    output = {"status": status, "scope": "tech265.44.2010", "run": started, "finished_at": now(), "lanes": results,
              "new_passed": totals(passed), "total_including_two_pilots": totals(passed+pilots), "receipts": receipts,
              "pilot_receipts": pilot_receipts, "failures": bad, "common_pressure_stopped": halted.is_set(),
              "numeric_sample_security_years_in_new_passed": sum(r["samples"] > 0 for r in passed),
              "formal_credit": 0, "formal_whole_bucket_ready": False}
    print(json.dumps(save(out / "RESULT.json", output), ensure_ascii=False), flush=True)
    return 0 if len(passed) == 30 and not bad else 2


if __name__ == "__main__":
    need(sys.argv[1:] == ["batch-001"], "EXACT_PRIVATE_B_OWNER_REQUIRED")
    raise SystemExit(run(HERE / "batch-001"))
