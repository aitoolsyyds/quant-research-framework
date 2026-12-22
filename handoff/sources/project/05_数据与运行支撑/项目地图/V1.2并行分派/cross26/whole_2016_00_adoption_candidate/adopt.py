"""Coordinator-only 2016/00 state posting via the original Cross26 three-book transaction."""
from pathlib import Path
from types import FunctionType
import json
import os
import subprocess
import sys
import time

import custody as C

HERE, SCOPE, KEYS, SAMPLES = C.HERE, C.SCOPE, C.KEYS, C.SAMPLES
ROOT = HERE / "ROOT_ACCEPTANCE.json"
POSTED = HERE / "FINAL_READBACK.json"
ENGINE = C.load(C.GOAL / "cross26_composite_adoption_candidate_v1/formal.py",
                "96855d986b640d9f95e4ca4a8d8f42a72a084d1cef07dea2b86b04fbab72988b",
                "_cross_2016_original_2011_formal_changes")
S, L = ENGINE.S, ENGINE.L
CTL, JOURNAL = S.CTL, S.WORK
AXIS, EVENT = ENGINE.AXIS, ENGINE.EVENT
LEDGER_PIN = C.pin(Path(L.__file__), "1b8b5f25638270ed2cd94178819e075574339c382cd6d8577f62eb38533b5926")
CANDIDATE_BASE = HERE / "AUTHORIZED_BASELINE"
need = C.need

sys.path.insert(0, str(C.PIPE / "scheduler_v2"))
from processes import process_identity


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == C.COORDINATOR, "COORDINATOR_ORIGINAL_CHAT_REQUIRED")


def save(path, body):
    L.durable(path, L.wire(body))
    L.sync_dir(path.parent)
    return C.pin(path)


def hashes(raw):
    return {name: L.sha(data) for name, data in raw.items()}


def verify_books(raw):
    progress = json.loads(raw[L.PROGRESS])
    metric = progress[AXIS]
    events = [row for line in raw[L.EVENTS].splitlines() if (row := json.loads(line)).get("event") == EVENT]
    es = {event["task_id"]: event for event in events}
    scopes = metric["accepted_scopes"]
    need(len(events) == len(es) == len(scopes) == metric["accepted_bucket_years"]
         and set(scopes) == set(es) and metric["accepted_keys"] == sum(r["keys"] for r in scopes.values())
         and metric["prespecified_state_cases"] == sum(r["prespecified_cases"] for r in scopes.values())
         and metric["finite_arithmetic_sample_cases"] == sum(r["finite_arithmetic_cases"] for r in scopes.values()),
         "OFFICIAL_CROSS26_AXIS_AND_EVENT_LEDGER_CONFLICT")
    for scope, row in scopes.items():
        event = es[scope]
        need((row["keys"], row["prespecified_cases"], row["finite_arithmetic_cases"], row["states"], row["evidence"]) ==
             (event["keys"], event["samples"], event["finite_arithmetic_samples"], event["states"], event["evidence"]),
             "OFFICIAL_CROSS26_EVENT_ROW_CONFLICT:" + scope)
    return progress, metric, es.get(SCOPE)


def projected(ctl, base, record, after, event_at=None):
    added, wanted = ENGINE.changes(ctl, {"raw": base}, [record])
    need(added == [SCOPE] and after[L.INDEX] == wanted[L.INDEX] == base[L.INDEX]
         and after[L.PROGRESS] == wanted[L.PROGRESS], "EXACT_ORIGINAL_SINGLE_SCOPE_PROGRESS_PROJECTION_REQUIRED")
    before_log = base[L.EVENTS]
    need(after[L.EVENTS].startswith(before_log) and after[L.EVENTS].endswith(b"\n")
         and len(after[L.EVENTS][len(before_log):].splitlines()) == 1, "EXACT_SINGLE_CROSS26_EVENT_APPEND")
    actual_event = json.loads(after[L.EVENTS][len(before_log):])
    expected_event = json.loads(wanted[L.EVENTS][len(before_log):])
    C.clock(actual_event["at"])
    if event_at is not None:
        C.ordered(event_at, actual_event["at"])
    need(actual_event | {"at": expected_event["at"]} == expected_event, "ORIGINAL_SINGLE_EVENT_PROJECTION_CHANGED")
    returned = verify_books(after)
    need(returned[2] == actual_event and ENGINE.changes(ctl, {"raw": after}, [record]) == ([], {}),
         "EXACTLY_ONCE_ORIGINAL_EVENT_REQUIRED")
    return actual_event


def baseline_at(ctl, cache, expected):
    if cache.exists():
        need(cache.is_dir() and cache.resolve() == cache and all(x.name in L.NAMES for x in cache.iterdir()),
             "FOREIGN_AUTHORIZED_BASELINE_CACHE")
    else:
        need(hashes(S.snapshot(ctl)["raw"]) == expected, "THREE_BOOK_BASELINE_MOVED_REQUIRE_NEW_APPROVAL")
        cache.mkdir()
        L.sync_dir(cache.parent)
    existing = {name: L.read(cache / name) for name in L.NAMES}
    if any(blob is None for blob in existing.values()):
        current = S.snapshot(ctl)["raw"]
        need(hashes(current) == expected, "INCOMPLETE_BASELINE_CACHE_WITH_MOVED_BOOKS")
        for name, blob in existing.items():
            if blob is None:
                L.durable(cache / name, current[name])
            else:
                need(L.sha(blob) == expected[name], "CROSS26_BASELINE_CACHE_DRIFT")
        L.sync_dir(cache)
        existing = {name: L.read(cache / name) for name in L.NAMES}
    need(hashes(existing) == expected and verify_books(existing)[2] is None, "INVALID_OR_ALREADY_POSTED_BASELINE")
    return existing


def read_pending(ctl, journal, expected, base, record, event_at):
    p = journal / "active.json"
    if not p.exists():
        need(not p.is_symlink(), "FOREIGN_ACTIVE_JOURNAL_SYMLINK")
        return False
    meta = C.read(C.pin(p), p)
    need(meta["schema_version"] == 1 and meta["ctl"] == str(ctl) and meta["files"] == list(L.NAMES)
         and meta["tasks"] == [SCOPE] and meta["before"] == expected, "FOREIGN_OR_UNAPPROVED_ACTIVE_JOURNAL_PRESERVED")
    staged = {name: L.read(journal / "staging" / name) for name in L.NAMES}
    need(hashes(staged) == meta["after"], "BROKEN_PRIVATE_STAGING_PRESERVED")
    projected(ctl, base, record, staged, event_at)
    return True


def transact(ctl, journal, cache, record, expected, *, event_at=None, before_replace=lambda _: None):
    """Use original compare-and-replace writer and journal, including a true partial retry."""
    need(ctl == ctl.resolve() and journal == journal.resolve() and cache == cache.resolve(),
         "CANONICAL_LEDGER_BUNDLE_REQUIRED")
    with L.writer(journal):
        p = journal / "active.json"
        if p.is_file():
            meta = C.read(C.pin(p), p)
            need(meta.get("tasks") == [SCOPE] and meta.get("before") == expected and meta.get("ctl") == str(ctl),
                 "FOREIGN_OR_UNAPPROVED_ACTIVE_JOURNAL_PRESERVED")
        base = baseline_at(ctl, cache, expected)
        if ctl == CTL:
            rows = [json.loads(line).get("task_id") for line in base[L.EVENTS].splitlines()]
            need(all(rows.count(task) == 1 for task in C.PRICE_TASKS),
                 "REQUIRE_POST_PRICE77_BASELINE_WITH_BOTH_UNIQUE_FORMAL_EVENTS")
        recovering = read_pending(ctl, journal, expected, base, record, event_at)
        recovered = L.recover(ctl, journal, before_replace=before_replace) if recovering else []
        before = S.snapshot(ctl)
        _, prev, seen = verify_books(before["raw"])
        if seen is None:
            need(hashes(before["raw"]) == expected, "UNAPPROVED_THREE_BOOK_BASELINE_CHANGED")
            tx = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": ENGINE.changes})
            added = tx(ctl, journal, before, [record], before_replace=before_replace)
        else:
            projected(ctl, base, record, before["raw"], event_at)
            added = []
        after = S.snapshot(ctl)["raw"]
        event = projected(ctl, base, record, after, event_at)
        need(not (journal / "active.json").exists(), "ACTIVE_JOURNAL_MUST_CLOSE_BEFORE_FINAL_READBACK")
    start_axis, end_axis = verify_books(base)[1], verify_books(after)[1]
    need(end_axis["accepted_bucket_years"] - start_axis["accepted_bucket_years"] == 1
         and end_axis["accepted_keys"] - start_axis["accepted_keys"] == KEYS
         and end_axis["prespecified_state_cases"] - start_axis["prespecified_state_cases"] == SAMPLES,
         "EXACT_SEPARATE_2016_00_OFFICIAL_DELTA")
    return {"added": added or recovered, "recovered": bool(recovered), "unique_event": event,
            "baseline": expected, "after": hashes(after), "official_bucket_years": end_axis["accepted_bucket_years"],
            "official_keys": end_axis["accepted_keys"], "repeat_added": 0}


def review_argv(run_ref):
    return [str(C.NATIVE), "-B", str(HERE / "custody.py"), "review-native", run_ref["sha256"]]


def actual_wait(board, argv, evidence):
    wref = C.pin(board / "WAIT.json")
    wait = C.read(wref, board / "WAIT.json")
    launch = C.read(wait["launch"], board / "LAUNCH.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["evidence"] == evidence and wait["evidence"] == evidence
         and launch["argv"] == argv and wait["pid"] == launch["pid"]
         and type(wait["native_exit"]) is int and isinstance(launch["identity"], list)
         and launch["identity"][0] == wait["pid"] and process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == C.pin(board / "stdout") and wait["stderr"] == C.pin(board / "stderr"),
         "EXACT_ACTUAL_DISPATCH_WAIT_RECEIPT_REQUIRED")
    C.ordered(launch["at"], wait["at"])
    return wref, wait


def dispatch(board, argv, evidence):
    board.mkdir()
    with (board / "stdout").open("xb") as out, (board / "stderr").open("xb") as err:
        with subprocess.Popen(argv, cwd=C.PROJECT, stdout=out, stderr=err, start_new_session=True) as child:
            identity = process_identity(child.pid)
            launch = save(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "argv": argv,
                          "pid": child.pid, "identity": list(identity) if identity else None,
                          "dispatcher_pid": os.getpid(), "evidence": evidence, "at": L.now()})
            code = child.wait()
    save(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "native_exit": code,
                              "launch": launch, "evidence": evidence, "at": L.now(),
                              "stdout": C.pin(board / "stdout"), "stderr": C.pin(board / "stderr")})
    return code


def approval(digest):
    ref = C.pin(ROOT, digest)
    root = C.read(ref, ROOT)
    run = root["collect_run"]
    board = HERE / "review-001"
    wait_ref, stop = actual_wait(board, review_argv(run), run)
    review = C.read(stop["stdout"], board / "stdout")
    baseline = root["baseline_books"]
    need(root["status"] == "ROOT_CROSS26_2016_00_STRUCTURE_AND_FIXED_CASES_ADOPTED"
         and root["issuer_chat"] == C.COORDINATOR and root["scope"] == review["scope"] == SCOPE
         and root["independent_native_review_wait"] == wait_ref and root["independent_native_review"] == stop["stdout"]
         and stop["native_exit"] == 0 and review["status"] == "PASS_2016_00_ORIGINAL_16_AB_AND_FULL_CHECK"
         and C.review_native(run) == review
         and review["run"] == run and root["same_inode_release"] == review["same_inode_release"]
         and root["price77_formal_predecessor"] == review["price77_formal_predecessor"]
         and root["full_check"] == review["independent_full_check"] and root["collection"] == review["collection"]
         and root["queue"] == review["queue"] and root["segment_completions"] == review["segment_completions"]
         and len(review["segment_completions"]) == 16
         and root["market_source_clock"] == review["market_source_clock"] == C.CLOCK
         and root["prespecified_state_samples"] == review["prespecified_state_samples"] == SAMPLES
         and root["keys"] == review["keys"] == KEYS and root["states"] == review["states"] == C.STATES
         and root["finite_arithmetic_sample_cases"] == review["finite_arithmetic_sample_cases"] ==
             root["accepted_usable_factor_definitions"] == 0
         and root["all_keys_independent_arithmetic"] is root["full_reference_pool_confirmed"] is
             root["efficacy_authorized"] is root["strict_historical_PIT"] is review["strict_historical_PIT"] is False
         and set(baseline) == set(L.NAMES)
         and all(Path(v["path"]) == CTL / n and len(v["sha256"]) == 64 for n, v in baseline.items()),
         "EXACT_NEW_2016_SCOPE_ROOT_APPROVAL_AND_REAL_NATIVE_FULL_REVIEW_REQUIRED")
    C.ordered(review["release_closed_at"], stop["at"], root["at"])
    auth = root["authorization_source"]
    auth_path = Path(auth["path"])
    need(auth_path.is_relative_to(C.PROJECT) and not auth_path.is_relative_to(HERE)
         and C.pin(auth_path) == auth, "EXISTING_SCOPE_AUTHORIZATION_EVIDENCE_REQUIRED")
    record = {"task": SCOPE, "evidence": ref, "root_document": root, "keys": KEYS,
              "states": C.STATES, "prespecified_cases": SAMPLES}
    return ref, root, record, {name: v["sha256"] for name, v in baseline.items()}


def post_argv(ref):
    return [str(C.NATIVE), "-B", str(HERE / "adopt.py"), "commit-child", ref["sha256"]]


def require_actual_dispatch(ref):
    argv = post_argv(ref)
    until = time.monotonic() + 6
    while time.monotonic() < until:
        for index in (1, 2):
            path = HERE / f"post-{index:03}" / "LAUNCH.json"
            if not path.is_file():
                continue
            launch = C.read(C.pin(path), path)
            if launch["pid"] == os.getpid():
                need(launch["dispatcher_pid"] == os.getppid() and launch["argv"] == argv
                     and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["evidence"] == ref
                     and launch["identity"] == list(process_identity(os.getpid())),
                     "ORIGINAL_ACTUAL_FORMAL_DISPATCH_REQUIRED")
                return
        time.sleep(0.03)
    raise ValueError("ACTUAL_FORMAL_DISPATCH_LAUNCH_MISSING")


def final_readback(digest):
    ref, root, record, expected = approval(digest)
    waits = [actual_wait(board, post_argv(ref), ref) for ordinal in (1, 2)
             if (board := HERE / f"post-{ordinal:03}").exists()]
    need(waits and waits[-1][1]["native_exit"] == 0 and (len(waits) == 1 or waits[0][1]["native_exit"] != 0)
         and not (JOURNAL / "active.json").exists(), "UNIQUE_ACTUAL_FORMAL_CHILD_WAIT_REQUIRED")
    receipt_ref, stop = waits[-1]
    receipt = C.read(stop["stdout"])
    after = S.snapshot(CTL)["raw"]
    base = {name: L.read(CANDIDATE_BASE / name) for name in L.NAMES}
    need(hashes(base) == expected and hashes(after) == receipt["after"], "EXACT_THREE_BOOK_READBACK_REQUIRED")
    event = projected(CTL, base, record, after, root["at"])
    need(event == receipt["unique_event"] and receipt["repeat_added"] == 0, "FORMAL_CHILD_RESULT_DRIFT")
    C.ordered(root["at"], event["at"], stop["at"])
    return {"status": "PASS_2016_00_CROSS26_FORMAL_READBACK", "scope": SCOPE, "root_approval": ref,
            "formal_wait": receipt_ref, "result": stop["stdout"], "formal_event": event,
            "formal_books": {name: C.pin(CTL / name) for name in L.NAMES},
            "same_inode_release": root["same_inode_release"], "original_independent_full_check": root["full_check"],
            "previous_keys": verify_books(base)[1]["accepted_keys"], "actual_added_keys": KEYS,
            "independent_fixed_states": SAMPLES, "finite_arithmetic_samples": 0, "repeat_added": 0}


def main(action, digest):
    if action == "final-readback":
        return final_readback(digest), 0
    coordinator()
    if action == "review":
        run_ref = C.pin(HERE / "COLLECT_RUN.json", digest)
        board = HERE / "review-001"
        code = dispatch(board, review_argv(run_ref), run_ref)
        return {"review_wait": C.pin(board / "WAIT.json")}, code
    ref, root, record, expected = approval(digest)
    if action == "commit-child":
        require_actual_dispatch(ref)
        return transact(CTL, JOURNAL, CANDIDATE_BASE, record, expected, event_at=root["at"]), 0
    need(action in ("post-once", "post-resume"), "UNKNOWN_ACTION")
    ordinal = 1 if action == "post-once" else 2
    board = HERE / f"post-{ordinal:03}"
    if ordinal == 2:
        _, failed = actual_wait(HERE / "post-001", post_argv(ref), ref)
        need(failed["native_exit"] != 0, "SUCCESSFUL_ORIGINAL_POST_CANNOT_BE_REDISPATCHED")
    else:
        need(not (HERE / "post-002").exists(), "RESUME_HISTORY_ALREADY_EXISTS")
    if board.exists():
        _, wait = actual_wait(board, post_argv(ref), ref)
        code = wait["native_exit"]
    else:
        code = dispatch(board, post_argv(ref), ref)
    if code != 0:
        return {"status": "REAL_POST_FAILED_PRESERVED", "wait": C.pin(board / "WAIT.json")}, code
    report = final_readback(digest)
    if POSTED.is_file():
        need(C.read(C.pin(POSTED)) == report, "EXISTING_FORMAL_READBACK_DRIFT")
    else:
        save(POSTED, report)
    return report, 0


if __name__ == "__main__":
    need(__debug__ and len(sys.argv) == 3, "ACTION_AND_EXACT_INPUT_SHA256_REQUIRED")
    result, exit_code = main(*sys.argv[1:])
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(exit_code)
