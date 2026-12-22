"""Accept the nine original PRICE77 fixed-endpoint buckets in the shared three books."""
from contextlib import contextmanager
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType

import native_proof as native
from inventory import BATCHES, FACTOR, PROJECT, need, raw_pin, read
from priority import OWNER, ordered, released

HERE = Path(__file__).resolve().parent
ENTRY = Path(__file__).resolve()
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
PLAN, FINAL = HERE / "PLAN.json", HERE / "FINAL_READBACK.json"
LEDGER = FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/ledger.py"
LEDGER_SHA = "1b8b5f25638270ed2cd94178819e075574339c382cd6d8577f62eb38533b5926"
WORK = LEDGER.parent / "export_work"
AXIS = "PRICE77_fixed_seed_single_endpoint_current"
SCHEMA = "PRICE77_REMAINING_NINE_FIXED_ENDPOINT_20201231_V1"
TASK = "price77.20201231.remaining-nine-64-fixed-endpoint"
EVENT = "PRICE77_FIXED_ENDPOINT_LIMITED_BATCH_ACCEPTED_V1"
BASE_TASKS = ("price77.20201231.verified-existing-six", "price77.20201231.resumed-05-06-and-first-28-31")
STATUS = "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
PIECES = [bucket for group in BATCHES.values() for bucket in group]
BEFORE, AFTER = (55, 243960, 2280), (64, 277130, 2590)
NAMES = ("自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json")
LATEST, CONTROL_EVENTS, PROGRESS = NAMES


def load_ledger():
    _, raw = raw_pin(LEDGER, LEDGER_SHA)
    sys.path.insert(0, str(LEDGER.parent))
    try:
        spec = importlib.util.spec_from_file_location("_price77_original_shared_three_book_ledger", LEDGER)
        ledger = importlib.util.module_from_spec(spec)
        exec(compile(raw, str(LEDGER), "exec"), vars(ledger))
    finally:
        sys.path.remove(str(LEDGER.parent))
    need(ledger.NAMES == NAMES, "PRICE77_ADOPT_ORIGINAL_BOOK_NAMES_DRIFT")
    return ledger


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == OWNER and sys.flags.optimize == 0,
         "PRICE77_NINE_USE_ORIGINAL_COORDINATOR_CHAT")


def snapshot(ledger, ctl):
    return {name: ledger.read(ctl / name) for name in NAMES}


def hashes(ledger, raw):
    return {name: ledger.sha(raw[name]) for name in NAMES}


def selected_events(raw, tasks):
    return [item for line in raw[CONTROL_EVENTS].splitlines()
            if (item := json.loads(line)).get("task_id") in tasks]


def axis_state(raw, totals):
    progress = json.loads(raw[PROGRESS])
    axis = progress[AXIS]
    buckets = axis["accepted_buckets"]
    need(raw[CONTROL_EVENTS].endswith(b"\n") and len(set(buckets)) == len(buckets)
         and (len(buckets), axis["accepted_keys"], axis["accepted_natives"]) == totals
         and axis["accepted_keys"] == 107 * axis["accepted_natives"]
         and (axis["planned_keys"], axis["planned_natives"]) == (AFTER[1], AFTER[2])
         and axis["independent_numeric_cases"] + axis["independent_nonfinite_cases"] == 2 * axis["accepted_natives"]
         and axis["all77_independent_arithmetic"] is axis["all_dates_complete"] is False,
         "PRICE77_ADOPT_BASE_OR_FINAL_ENDPOINT_AXIS_DRIFT")
    return progress, axis


def event_for(proof, when):
    return {"event": EVENT, "task_id": TASK, "period": "20201231", "buckets": PIECES, "added_keys": native.CENSUS_KEYS,
            "accepted_keys": AFTER[1], "independent_numeric_cases": proof["finite"],
            "independent_nonfinite_cases": proof["nonfinite"], "fixed_endpoint_only": True,
            "all77_independent_arithmetic": False, "fullhistory": False, "effects": False, "evidence": proof, "at": when}


def projected(ledger, before, proof, when):
    counts = native.summarize(proof["rows"])
    need(all(proof[key] == amount for key, amount in counts.items()), "PRICE77_ADOPT_PROOF_AGGREGATE_DRIFT")
    need(before[LATEST] is not None and not selected_events(before, {TASK}), "PRICE77_ADOPT_EXISTING_EVENT_OR_INDEX_MISSING")
    old = selected_events(before, BASE_TASKS)
    need([row["task_id"] for row in old] == list(BASE_TASKS) and [row["accepted_keys"] for row in old] == [228338, BEFORE[1]]
         and all(row["event"] == EVENT and row["fixed_endpoint_only"] is True for row in old),
         "PRICE77_ADOPT_ORIGINAL_55_BOOK_EVENTS_REQUIRED")
    progress, axis = axis_state(before, BEFORE)
    need(not set(axis["accepted_buckets"]).intersection(PIECES), "PRICE77_ADOPT_ALREADY_ACCEPTED_BUCKET_PRESERVE")
    axis["accepted_buckets"].extend(PIECES)
    axis["accepted_keys"] += proof["keys"]
    axis["accepted_natives"] += proof["natives"]
    axis["independent_numeric_cases"] += proof["finite"]
    axis["independent_nonfinite_cases"] += proof["nonfinite"]
    axis["latest_receipts"].extend(row["independent"]["path"] for row in proof["rows"])
    axis["percent"] = 100 * axis["accepted_keys"] / axis["planned_keys"]
    axis["scope"] = ("One fixed endpoint, 64 complete buckets with full keys, ordered dependencies and independently "
                     "checked EMA30/Wilder RSI14 cases. Other source arithmetic, all dates and efficacy remain pending.")
    progress["at"] = when
    event = event_for(proof, when)
    appended = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    out = dict(before)
    out[CONTROL_EVENTS] += appended
    out[PROGRESS] = ledger.wire(progress)
    axis_state(out, AFTER)
    return out, event


def write(ledger, path, value):
    ledger.durable(path, ledger.wire(value))
    ledger.sync_dir(path.parent)
    return raw_pin(path)[0]


def transact(ledger, ctl, work, base, target, event, *, before_replace=lambda _: None):
    prior, expected = hashes(ledger, base), hashes(ledger, target)
    current = snapshot(ledger, ctl)
    journal_path = work / "active.json"
    recovered = False
    if journal_path.is_file():
        journal = json.loads(ledger.read(journal_path))
        need(journal["tasks"] == [TASK] and journal["before"] == prior and journal["after"] == expected,
             "PRICE77_ADOPT_FOREIGN_ACTIVE_JOURNAL_PRESERVED")
        need(ledger.recover(ctl, work, before_replace=before_replace) == [TASK], "PRICE77_ADOPT_ORIGINAL_RECOVERY_FAILED")
        recovered = True
    elif hashes(ledger, current) != expected:
        need(hashes(ledger, current) == prior, "PRICE77_ADOPT_SHARED_BOOKS_CHANGED_PRESERVE")
        hook = vars(ledger) | {"changes": lambda *_: ([TASK], target)}
        commit = FunctionType(ledger.commit.__code__, hook, ledger.commit.__name__, ledger.commit.__defaults__)
        need(commit(ctl, work, {"raw": current}, (), before_replace=before_replace) == [TASK],
             "PRICE77_ADOPT_ORIGINAL_COMMIT_FAILED")
    observed = snapshot(ledger, ctl)
    need(observed == target and selected_events(observed, {TASK}) == [event] and not journal_path.is_file(),
         "PRICE77_ADOPT_REQUIRE_UNIQUE_EVENT_AND_EXACT_THREE_BOOK_READBACK")
    return {"recovered": recovered, "repeat_added": 0, "books": expected, "formal_event": event}


def preflight(ledger):
    proof = native.collect()
    if PLAN.is_file():
        _, plan, _, _, event = checked_plan(ledger, raw_pin(PLAN)[0]["sha256"], proof=proof)
        if FINAL.is_file() or selected_events(snapshot(ledger, CONTROL), {TASK}):
            need(event["evidence"] == plan["proof"], "PRICE77_ADOPT_EXISTING_TERMINAL_EVIDENCE_DRIFT")
        return {"status": "PRICE77_NINE_ORIGINAL_TERMINALS_AND_PLAN_READBACK", "scope": SCHEMA,
                "proof": proof, "plan": raw_pin(PLAN)[0]}
    floor = native.priority.overall(proof["same_inode"])
    need(all(proof["prior"][k] == floor[k] for k in native.CHRONOLOGY),
         "PRICE77_ADOPT_ACTUAL_PRIORITY_RECEIPTS_CHANGED")
    base = snapshot(ledger, CONTROL)
    projected(ledger, base, proof, ledger.now())
    return {"status": "PRICE77_NINE_ACTUAL_TERMINALS_READY_FOR_FORMAL_PLAN", "scope": SCHEMA,
            "proof": proof, "before": hashes(ledger, base)}


def prepare(ledger):
    coordinator()
    state = preflight(ledger)
    if "plan" in state:
        return state["plan"]
    base = snapshot(ledger, CONTROL)
    need(hashes(ledger, base) == state["before"] and not (WORK / "active.json").exists(),
         "PRICE77_ADOPT_SHARED_BOOKS_OR_ACTIVE_JOURNAL_CHANGED")
    when = ledger.now()
    ordered(state["proof"]["closed_at"], when)
    target, event = projected(ledger, base, state["proof"], when)
    folder = HERE / "baseline"
    folder.mkdir(exist_ok=True)
    for name, raw in base.items():
        path = folder / name
        if path.exists():
            need(ledger.read(path) == raw, "PRICE77_ADOPT_DUPLICATE_OR_INCOMPLETE_BASELINE_PRESERVED")
        else:
            ledger.durable(path, raw)
    ledger.sync_dir(folder)
    return write(ledger, PLAN, {"schema": SCHEMA, "issuer_chat": OWNER, "before": state["before"],
               "after": hashes(ledger, target), "proof": state["proof"], "event": event, "entry": raw_pin(ENTRY)[0],
               "native_proof_entry": raw_pin(Path(native.__file__).resolve())[0], "at": when})


def checked_plan(ledger, sha, *, proof=None):
    ref, plan = read(PLAN)
    need(sha == ref["sha256"] and plan["schema"] == SCHEMA and plan["issuer_chat"] == OWNER
         and plan["entry"] == raw_pin(ENTRY)[0] and plan["native_proof_entry"] == raw_pin(Path(native.__file__).resolve())[0],
         "PRICE77_ADOPT_EXACT_COORDINATOR_PLAN_REQUIRED")
    proof = native.collect() if proof is None else proof
    need(proof == plan["proof"], "PRICE77_ADOPT_FROZEN_NATIVE_PROOF_CHANGED")
    base = {name: ledger.read(HERE / "baseline" / name) for name in NAMES}
    target, event = projected(ledger, base, proof, plan["at"])
    need(hashes(ledger, base) == plan["before"] and hashes(ledger, target) == plan["after"] and event == plan["event"],
         "PRICE77_ADOPT_SEALED_PLAN_OR_BASE_BOOKS_DRIFT")
    return ref, plan, base, target, event


@contextmanager
def existing_lock(path, expected=None):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(fd.fileno())
        current = path.stat()
        identity = {"path": str(path), "device": st.st_dev, "inode": st.st_ino}
        need((st.st_dev, st.st_ino) == (current.st_dev, current.st_ino) and (expected is None or expected == identity),
             "PRICE77_ADOPT_WRONG_OR_REPLACED_EXISTING_LOCK")
        yield identity


def invocation(plan, attempt):
    return [sys.executable, "-B", str(ENTRY), "post", plan["sha256"], attempt.name]


def attempts():
    return [HERE / name for name in ("post-001", "post-002") if (HERE / name).exists()]


def proc_identity(pid):
    # Use the same process identity representation as the original supervisor.
    return native.managed.runtime("batch-01").process_identity(pid)


def launch_ref(attempt, plan):
    ref, launch = read(attempt / "POST_LAUNCH.json")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCHEMA and launch["plan"] == plan
         and launch["argv"] == invocation(plan, attempt) and launch["identity"][0] == launch["pid"],
         "PRICE77_ADOPT_WRONG_ACTUAL_FORMAL_LAUNCH")
    return ref, launch


def post(ledger, sha, attempt_name):
    coordinator()
    attempt = HERE / attempt_name
    need(attempt in attempts(), "PRICE77_ADOPT_DISPATCH_ATTEMPT_REQUIRED")
    ref, plan, base, target, event = checked_plan(ledger, sha)
    checker = native.managed.runtime("batch-01")
    launched = checker.await_launch(attempt / "POST_LAUNCH.json")
    lr, launch = launch_ref(attempt, ref)
    need(launch == launched and launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid()
         and launch["identity"] == list(proc_identity(os.getpid())), "PRICE77_ADOPT_ACTUAL_FORMAL_CHILD_CUSTODY")
    with existing_lock(native.LOCK, plan["proof"]["same_inode"]) as held:
        acquired = ledger.now()
        with existing_lock(WORK / "export.lock"):
            result = transact(ledger, CONTROL, WORK, base, target, event)
    closed = ledger.now()
    ordered(plan["proof"]["closed_at"], launch["at"], acquired, closed)
    release = held | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                      "acquired_at": acquired, "closed_at": closed, "launch": lr, "plan": ref}
    closure = write(ledger, attempt / "FORMAL_SAME_INODE_RELEASE.json", release)
    return result | {"production_release": closure, "plan": ref}


def actual_wait(attempt, plan):
    wr, wait = read(attempt / "POST_WAIT.json")
    lr, launch = launch_ref(attempt, plan)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == SCHEMA and type(wait["exit"]) is int
         and wait["pid"] == launch["pid"] and wait["launch"] == lr
         and proc_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == raw_pin(attempt / "post.stdout")[0]
         and wait["stderr"] == raw_pin(attempt / "post.stderr")[0], "PRICE77_ADOPT_REAL_PARENT_WAIT_REQUIRED")
    ordered(launch["at"], wait["at"])
    return wr, wait


def final_readback(ledger, *, seal=False):
    pref, plan, _, target, event = checked_plan(ledger, raw_pin(PLAN)[0]["sha256"])
    waits = [(a, *actual_wait(a, pref)) for a in attempts()]
    need(waits and native.zero(waits[-1][2]["exit"]) and all(not native.zero(w[2]["exit"]) for w in waits[:-1]),
         "PRICE77_ADOPT_UNIQUE_REAL_SUCCESSFUL_FORMAL_PARENT_REQUIRED")
    attempt, wref, wait = waits[-1]
    result = read(Path(wait["stdout"]["path"]), wait["stdout"])[1]
    sure = result["production_release"]
    release = native.checked(sure, attempt / "FORMAL_SAME_INODE_RELEASE.json")
    need(released(release, plan["proof"]["same_inode"]) and release["launch"] == wait["launch"]
         and release["plan"] == result["plan"] == pref and result["formal_event"] == event,
         "PRICE77_ADOPT_FORMAL_SAME_INODE_RELEASE_OR_EVENT_CHANGED")
    ordered(plan["proof"]["closed_at"], release["acquired_at"], release["closed_at"], wait["at"])
    final = {"status": STATUS, "scope": SCHEMA, "plan": pref, "post_wait": wref,
             "formal_event": event, "books": plan["after"], "same_inode_release": plan["proof"]["same_inode_release"],
             "formal_same_inode_release": sure, "accepted_buckets": 64, "accepted_keys": 277130,
             "added_keys": 33170, "numeric_samples": plan["proof"]["finite"], "nonfinite_samples": plan["proof"]["nonfinite"],
             "fullhistory": False, "effects": False, "all77_independent_arithmetic": False, "formal_written": True}
    if FINAL.is_file():
        old = read(FINAL)[1]
        need(old == final, "PRICE77_ADOPT_EXISTING_FINAL_RECEIPT_DRIFT")
        observed = snapshot(ledger, CONTROL)
        _, axis = axis_state(observed, AFTER)
        _, expected = axis_state(target, AFTER)
        need(axis == expected and selected_events(observed, {TASK}) == [event],
             "PRICE77_ADOPT_HISTORICAL_FINAL_EVENT_OR_AXIS_CHANGED")
        return old
    need(snapshot(ledger, CONTROL) == target and not (WORK / "active.json").exists(),
         "PRICE77_ADOPT_FINAL_THREE_BOOKS_OR_JOURNAL_NOT_CURRENT")
    if seal:
        write(ledger, FINAL, final)
    return final


def post_once(ledger, sha):
    coordinator()
    ref, _, _, _, _ = checked_plan(ledger, sha)
    seen = [(a, *actual_wait(a, ref)) for a in attempts()]
    if seen and native.zero(seen[-1][2]["exit"]):
        return final_readback(ledger, seal=True)
    need(len(seen) < 2, "PRICE77_ADOPT_FAILED_POST_ATTEMPTS_PRESERVED")
    board = HERE / f"post-{len(seen)+1:03}"
    board.mkdir()
    argv = invocation(ref, board)
    with (board / "post.stdout").open("xb") as out, (board / "post.stderr").open("xb") as err, subprocess.Popen(
        argv, cwd=PROJECT, stdout=out, stderr=err, start_new_session=True
    ) as child:
        ident = proc_identity(child.pid)
        need(ident is not None, "PRICE77_ADOPT_FOLLOW_ACTUAL_POST_IDENTITY_REQUIRED")
        lr = write(ledger, board / "POST_LAUNCH.json",
                   {"source": "ACTUAL_CHILD_LAUNCH", "scope": SCHEMA, "plan": ref, "pid": child.pid, "argv": argv,
                    "dispatcher_pid": os.getpid(), "identity": list(ident), "at": ledger.now()})
        code = child.wait()
    write(ledger, board / "POST_WAIT.json",
          {"source": "ACTUAL_PARENT_WAIT", "scope": SCHEMA, "pid": child.pid, "launch": lr, "exit": code, "at": ledger.now(),
           "stdout": raw_pin(board / "post.stdout")[0], "stderr": raw_pin(board / "post.stderr")[0]})
    need(native.zero(code), "PRICE77_ADOPT_ACTUAL_FORMAL_CHILD_FAILED_PRESERVE")
    return final_readback(ledger, seal=True)


def main(args):
    ledger = load_ledger()
    match args:
        case ["preflight"]:
            return preflight(ledger)
        case ["plan"]:
            return prepare(ledger)
        case ["post", sha, attempt]:
            return post(ledger, sha, attempt)
        case ["post-once", sha]:
            return post_once(ledger, sha)
        case ["final-readback"]:
            return final_readback(ledger)
        case _:
            raise ValueError("PRICE77_ADOPT_UNKNOWN_COMMAND")


if __name__ == "__main__":
    try:
        print(json.dumps(main(sys.argv[1:]), ensure_ascii=False))
    except (AssertionError, KeyError, OSError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "PENDING_OR_REFUSED_PRICE77_NINE_ADOPTION", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
