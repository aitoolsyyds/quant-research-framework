"""Read the permitted frozen metadata and exercise only this directory's private fixtures."""

import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import controller as c


def guarded(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        assert path.name not in {"v12-heavy.lock", "export.lock"}, "REAL_LOCK_FORBIDDEN"
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_CREAT | os.O_APPEND):
            assert path.is_relative_to(c.HERE) or path == Path(os.devnull), "OUTSIDE_PRIVATE_FIXTURE"
    assert not event.startswith("socket."), "NO_NETWORK"


def refuse(action, phrase):
    try:
        action()
    except (AssertionError, ValueError, OSError) as error:
        assert phrase in str(error), str(error)
    else:
        raise AssertionError(f"accepted invalid fixture: {phrase}")


def save(path, value):
    path.write_text(json.dumps(value))
    return c.A.pin(path)


def stage_order(rt, root, now, slot):
    stage = {"predecessors": {"cross_release_at": now, "wave32_formal_wait": slot},
             "shared_lock": {"path": str(root / "private.lock"), "device": 1, "inode": 2},
             "baseline": {"fiscal_transaction_files": {}, "task_identity": "fixture-only"}}
    ref = c.A.pin(root / "STAGING.json")
    order = rt["order_binding"](stage, ref) | {"issuer_chat": c.ISSUER, "status": "RELEASED_FOR_THIS_SCOPE",
             "start_at": "2026-12-09T00:00:03+00:00", "end_at": "2026-12-09T00:00:05+00:00"}
    observe = "2026-12-09T00:00:04+00:00"
    rt["check_order"](order, stage, ref, now=observe)
    refuse(lambda: rt["check_order"](order | {"scope": c.prior.SCOPE}, stage, ref, now=observe), "WRONG_ORDER_SCOPE")
    refuse(lambda: rt["check_order"](order, stage, ref, now="2026-12-09T00:00:05+00:00"),
           "CONTROLLER_WINDOW_NOT_CURRENT")


def native_fixtures(root):
    home = root / "attempt-001"
    home.mkdir()
    board = home / "controller_launch"
    code = root / "stub.py"
    code.write_text("""
import fcntl, json, os, sys, time
from pathlib import Path
mode = sys.argv[1]
time.sleep(0.15)
if mode == 'run':
    sys.exit(23)
assert mode == 'child'
phase, fd, scope = sys.argv[2:]
assert scope == 'private-stage'
fd = int(fd)
file = Path(__file__).with_name('private.lock')
st = os.fstat(fd)
assert (st.st_dev, st.st_ino) == (file.stat().st_dev, file.stat().st_ino)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
print(json.dumps({'phase': phase, 'pid': os.getpid(), 'ppid': os.getppid(), 'inode': st.st_ino}))
sys.exit(8 if phase == 'check' and Path(__file__).with_name('fail-b').exists() else 0)
""")
    stage = save(home / "STAGING.json", {"scope": c.SCOPE})
    order = save(home / "CONTROLLER_ORDER.json", {"fixture_only": True})
    entry, _ = c.phase_runtime({"__name__": "__main__"}, c.HERE / "run.py", 1)
    assert entry["CODE"] == c.HERE / "run.py" and entry["BASELINE"] == (118, 45401796)
    assert entry["dispatch"].__code__ is c.prior.dispatch.__code__
    assert entry["child"].__code__ is c.prior.child.__code__
    assert entry["check"].__code__ is c.prior.check.__code__
    dispatch = c.prior.rebound(entry["dispatch"], CODE=code, HOME=home, BOARD=board,
                              save=save, pre_admission=lambda *_: ({}, stage, {}, order))
    assert dispatch(stage["sha256"], order["sha256"]) == 23
    before = {path: c.A.pin(path) for path in home.rglob("*") if path.is_file()}
    retry = lambda: c.cold_retry(home, code, c.SCOPE, c.A.pin, c.prior.source.bound,
                                c.A.process_identity, c.A.PYTHON)
    proof = retry()
    assert proof["failed_wait"] == c.A.pin(board / "WAIT.json")
    assert c.A.read(board / "WAIT.json")["native_exit"] == 23
    assert {path: c.A.pin(path) for path in before} == before
    staged_run = home / "run-001"
    staged_run.mkdir()
    save(staged_run / "admission.json", {"fixture_only": True})
    assert retry() == proof
    (staged_run / "output").mkdir()
    refuse(retry, "COLD_RETRY_PRESERVE_PARTIAL_NATIVE_OUTPUT_OR_PHASE")
    refuse(lambda: c.cold_retry(root / "unobserved", code, c.SCOPE, c.A.pin,
                              c.prior.source.bound, c.A.process_identity, c.A.PYTHON),
           "COLD_RETRY_REQUIRES_PRESERVED_ACTUAL_FAILED_ATTEMPT")
    recovered, _ = c.phase_runtime({"__name__": "__main__"}, c.HERE / "retry.py", 2)
    assert recovered["HOME"] != entry["HOME"] and recovered["ORDER"] != entry["ORDER"]
    assert recovered["STAGING"] != entry["STAGING"]
    stage_order(entry, home, "2026-12-09T00:00:02+00:00", proof["failed_wait"])

    supervisor = entry["load"]("_wave22_private_original_supervisor", entry["SUPERVISOR"],
                               entry["PINNED_CODE"][entry["SUPERVISOR"]])
    supervisor.CODE = code
    lock = root / "private.lock"
    lock.touch()
    with lock.open("rb") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        held = os.fstat(handle.fileno())
        for statuses in ((0, 0), (0, 8)):
            verdict = statuses[1]
            supervisor.RUN = root / f"native-phases-b-{verdict}"
            supervisor.RUN.mkdir()
            if verdict:
                (root / "fail-b").touch()
            for phase, status in zip(("compute", "check"), statuses, strict=True):
                assert supervisor.launch(phase, handle, "private-stage") == status
                observed = c.A.read(supervisor.RUN / f"{phase}.exit.json")
                launch = c.prior.source.bound(observed["launched"])
                row = json.loads((supervisor.RUN / f"{phase}.log").read_text())
                assert observed["source"] == "OWN_SUBPROCESS_WAIT" and observed["exit_code"] == status
                assert observed["pid"] == launch["pid"] == row["pid"] and row["ppid"] == os.getpid()
                assert row["phase"] == phase and launch["heavy_lock_inode"] == row["inode"] == held.st_ino
    with lock.open("rb") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert os.fstat(handle.fileno()).st_ino == held.st_ino
    return {"actual_parent_exit": 23, "native_phase_exits": [[0, 0], [0, 8]],
            "real_private_descriptor_reacquired_and_closed": True,
            "previous_owner_bytes_preserved": True, "partial_output_refused": True, "unobserved_exit_refused": True,
            "new_owner_requires_new_order": True, "wrong_scope_and_expired_order_refused": True}


def pair_fixtures(root):
    folder = root / "wave32"
    folder.mkdir()
    count = (b'{"old": true}\n')
    events = [{"slots": [scope], "effects": False} for scope in (c.MONTH_SCOPE, c.DAY_SCOPE)]
    append = b"".join((json.dumps(value) + "\n").encode() for value in events)
    original = {"bytes": len(count), "sha256": sha256(count).hexdigest()}
    assert c.exact_appends(original, count + append, {"events": events}) == [{"old": True}]
    refuse(lambda: c.exact_appends(original, count + append + count, {"events": events}),
           "ONLY_EXACT_TWO_WAVE32_FORMAL_EVENTS_ALLOWED")
    refuse(lambda: c.exact_appends(original, count + append, {"events": events[::-1]}),
           "ONLY_EXACT_TWO_WAVE32_FORMAL_EVENTS_ALLOWED")
    lock = {"path": str(root / "private.lock"), "device": 1, "inode": 2}
    pair = save(folder / "RESULT.json", {"fixture_only": True})
    wait_row = {"source": "ACTUAL_PARENT_WAIT", "native_exit": 0, "at": "2026-12-09T00:00:01+00:00"}
    wait = save(folder / "WAIT.json", wait_row)
    release_row = (lock | {"pair_result": pair, "parent_actual_wait": wait, "acquired": True, "closed": True,
                           "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                           "acquired_at": "2026-12-09T00:00:02+00:00", "closed_at": "2026-12-09T00:00:03+00:00"})
    release = save(folder / "SAME_INODE_RELEASE.json", release_row)
    formal = {"pair": pair, "parent_actual_wait": wait, "same_inode_release": release}
    c.wave32_release(pair, wait, release, wait_row, release_row, lock, formal)
    for row in (release_row | {"inode": 3}, release_row | {"closed": False},
                release_row | {"acquired_at": "2026-12-09T00:00:00+00:00"}):
        refuse(lambda: c.wave32_release(pair, wait, release, wait_row, row, lock, formal),
               "WAVE32_ACTUAL_PARENT_SAME_INODE_RELEASE_REQUIRED")
    return {"exact_events": 2, "extra_or_out_of_order_event_refused": True,
            "wrong_inode_unclosed_and_reversed_clock_refused": True}


def formal_fixtures(root):
    monthly = root / "private-wave32-formal"
    month_admission = monthly / "admission"
    month_admission.mkdir(parents=True)
    now = "2026-12-09T00:00:01+00:00"
    job = "private-wave32"
    put = lambda name, row: save(monthly / name, row)
    result = put("FORMAL_POST.json", {"fixture_only": True})
    final = put("FINAL_READBACK.json", {"formal_post": result})
    plan = {"fixture_only": True, "pair": [c.DAY_SCOPE, c.MONTH_SCOPE]}
    grant = save(month_admission / "MODERATOR_WAVE32_ACTUAL_PAIR_GRANT.json", plan)
    planned = put("FORMAL_PLAN.json", plan)
    argv = [str(c.A.PYTHON), "-I", "-B", "-u", str(month_admission / "adopt.py"),
            "post-for-coordinator", "--job", job, "--grant", grant["path"], "--grant-sha256", grant["sha256"]]
    launch = put("POST_LAUNCH.json", {"at": now, "pid": 17,
                 "intent": put("POST_INTENT.json", {"at": now, "grant": grant, "argv": argv})})
    stdout = put("post.stdout", {"status": "NATIVE_PAIR_FORMAL_READBACK_PASSED",
                                "formal_post": result, "repeat_added": 0})
    stderr = put("post.stderr", {})
    expected = {"source": "ACTUAL_PARENT_WAIT", "launch": launch, "at": now, "pid": 17,
                "native_exit": 0, "stdout": stdout, "stderr": stderr}
    waited = put("POST_WAIT.json", expected)
    original = c.MONTH32
    c.MONTH32 = monthly
    try:
        assert c.formal_wait(final, result, job) == (waited, now, planned, plan)
        refuse(lambda: c.formal_wait(final, result, "other-job"), "WAVE32_ACTUAL_FORMAL_PARENT_WAIT_REQUIRED")
        put("POST_WAIT.json", expected | {"native_exit": 4})
        refuse(lambda: c.formal_wait(final, result, job), "WAVE32_ACTUAL_FORMAL_PARENT_WAIT_REQUIRED")
    finally:
        c.MONTH32 = original
    return {"plan_and_grant_bind_to_wait": True, "wrong_scope_or_failed_formal_parent_refused": True}


if __name__ == "__main__":
    sys.addaudithook(guarded)
    with TemporaryDirectory(prefix="test-", dir=c.HERE) as folder:
        root = Path(folder)
        assert not (c.HERE / "attempt-001").exists() and not (c.HERE / "attempt-002").exists()
        private = native_fixtures(root)
        pair = pair_fixtures(root) | formal_fixtures(root)
        readonly = c.exact(c.A.pin(c.PRE32), c.PRE32)
        files = readonly["formal_three_books_at_readback"]
        fiscal = c.A.read(Path(files[c.GUARD.PROGRESS]["path"]))["FISCAL162_formal_axis_current"]
        index = c.A.read(Path(files[c.GUARD.INDEX]["path"]))
        previous, terminal, _ = c.prior_baseline(c.A.pin(c.PRIOR_FORMAL), files, index, fiscal)
        source, checked = c.frozen_inputs(readonly)
        real = {"previous_official_months": previous["official_months"], "previous_official_keys": previous["official_keys"],
                "previous_actual_A_B_keys": terminal["keys"], "current_original_native_preflight_exit": checked["exit"],
                "current_candidate_keys": checked["stdout"]["keys"], "numeric_body_opens": checked["stdout"]["numeric_body_opens"],
                "frozen_inputs": len(source["prepared_manifest"]),
                "planned_independent_keys": sum(row["frozen_sample_count"] for row in source["expected"].values())}
    print(json.dumps(dict(status="PASS_PRIVATE_NATIVE_CANDIDATE_CHECKS", real_readonly=real, private=private,
                          wave32_private=pair, production_started=False, production_lock_opened=False,
                          formal_written=False), ensure_ascii=False))
