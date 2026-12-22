"""Actual bounded private child processes and private descriptor recovery for bridge tests."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME))
import bridge as B


def now():
    return datetime.now(timezone.utc).isoformat()


def publish(path, row):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as out:
        json.dump(row, out)
    return B.pin_bytes(path)[0]


def test_context(root):
    cross = root / "cross" / "candidate" / "managed"
    owner = root / "owner"
    books = root / "books"
    pair = root / "technical" / "pair"
    lock = root / "private.lock"
    lock.touch(exist_ok=True)
    return B.Readback(cross, owner, books, lock, pair, Path(sys.executable), {
        p: B.pin_bytes(p)[0]["sha256"] for p in (cross / "managed.py", cross / "follow.py", pair / "pair.py")
    }, root)


def private_native_child(home, digest):
    context = test_context(home)
    ref, slot = B.read(context.slot)
    assert ref["sha256"] == digest
    path = context.attempt / "LAUNCH.json"
    for _ in range(100):
        if path.exists() and path.stat().st_size:
            break
        time.sleep(0.01)
    launch = B.read(path)[1]
    assert launch["pid"] == os.getpid()
    sandbox = B.read(home / "fixture.json")[1]
    phases = {}
    with context.lock.open("rb") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(lease.fileno())
        lease_id = {"path": str(context.lock), "device": st.st_dev, "inode": st.st_ino}
        acquire = publish(context.attempt / "LOCK_ACQUIRED.json", lease_id | {
            "slot": ref, "pid": os.getpid(), "at": now(),
            "daily_month_real_release": slot["daily_month"]["refs"]["same_inode_release"],
        })
        native = context.attempt / "native" / B.TASK
        for role, requested in (("compute", sandbox["a"]), ("check", sandbox["b"])):
            argv = [sys.executable, "-I", "-B", "-c", f"raise SystemExit({requested})"]
            with subprocess.Popen(argv, pass_fds=(lease.fileno(),)) as child:
                ident = [child.pid, f"private-real-wait-for-{child.pid}"]
                phases[f"{role}_launch"] = publish(native / f"{role}.launch.json",
                    {"pid": child.pid, "identity": ident, "rss_cap": 1 << 30, "argv": argv})
                code = child.wait(timeout=4)
            phases[f"{role}_exit"] = publish(native / f"{role}.exit.json",
                {"source": "OWN_SUBPROCESS_WAIT", "pid": ident[0], "identity": ident, "native_exit": code,
                 "reason": None, "peak_sampled_rss": 0})
            if code:
                return code
        validation = context.owner / "validation_output"
        scope = {"year": "2017", "bucket": 0}
        phases["original_partial_check"] = publish(validation / "PARTIAL_CHECK.json",
            {"status": "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE", "complete": False, "differences": 0,
             "selected_days": B.DAYS, "states": {"HELD": 16484}, "independent_samples": 46, "full_keys": 16484, "scope": scope})
        check_launch = B.read(native / "check.launch.json")[1]
        proof = publish(validation / "PAIR_VALIDATION.json",
            {"kind": "NEW_NATIVE_SEGMENT", "keys": 16484, "offsets": [0, 8], "formal_credit": 0, "scope": scope,
             "status": "ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS", "full_year_pass": False, "all_key_arithmetic": False,
             "launch": phases["compute_launch"], "exit": phases["compute_exit"], "partial_check": phases["original_partial_check"],
             "validation_launch_argv": check_launch["argv"], "validation_pid": check_launch["pid"]})
        completion = publish(context.owner / "COMPLETED.json",
            {"status": "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE", "validated_group": {
                "proof": proof, "check_launch": phases["check_launch"], "check_exit": phases["check_exit"],
                "expected_validation_argv": check_launch["argv"]}})
    result = {"status": B.RESULT, "scope": B.SCOPE, "segment": B.SEGMENT, "slot": ref, "acquisition": acquire,
              "keys": 16484, "fixed_HELD_samples": 46, "formal_credit": 0, "full_bucket_year": False,
              "descriptor_closed": True, "completion": completion, "native_phases": phases, "at": now()}
    publish(context.attempt / "RESULT.json", result)
    print(json.dumps(result))
    return 0


def setup(root, a=0, b=0):
    root.mkdir()
    lock = root / "private.lock"
    lock.touch()
    cross = root / "cross" / "candidate" / "managed"
    pair = root / "technical" / "pair"
    cross.mkdir(parents=True)
    pair.mkdir(parents=True)
    (cross / "follow.py").write_text("# private follower source pin\n")
    (cross / "managed.py").write_text(
        f"import runpy, sys\nm = runpy.run_path({str(Path(__file__))!r})\n"
        f"raise SystemExit(m['private_native_child'](m['Path']({str(root)!r}), sys.argv[2]))\n")
    (pair / "pair.py").write_text(
        f"import pathlib, sys\nassert sys.argv[1:] == ['order-fields', '--attempt', 'attempt-001']\n"
        f"sys.stdout.write(pathlib.Path({str(root / 'unsigned.json')!r}).read_text())\n")
    ctx = test_context(root)
    inode = B.lock_identity(lock)
    r = publish(root / "day-month-release.json", {"fixture": True})
    f = publish(root / "day-month-formal.json", {"fixture": True})
    pre = {"lease": inode, "paired_release": r, "paired_formal": f, "formal_at": now()}
    pair_source = B.pin_bytes(pair / "pair.py")[0]
    publish(root / "unsigned.json", {"pair_slot": {
        "decision": "CONTINUE_2010_188808_AND_2011_198252_ON_ONE_INHERITED_LEASE", "attempt": B.ATTEMPT,
        "issuer": B.ISSUER, "scopes": B.SCOPES, "predecessor": pre, "sources": [pair_source],
        "maximum_minutes": 30, "combined_worker_rss_cap": 2 << 30,
    }, "lane11_order": {"decision": "CONTINUE_TECH265_44_2011_198252_FROM_56_BLOCKS_ONLY", "attempt": B.ATTEMPT,
                        "binding": {"scope": B.SCOPES["198252"], "issuer": B.ISSUER,
                                    "lease_path": str(lock), "max_minutes": 50}, "predecessor": pre}})
    publish(root / "fixture.json", {"a": a, "b": b})
    publish(ctx.books / "阶段进度百分比_当前.json", {B.AXIS: {"accepted_scopes": ["cross26.00.2016"]}})
    publish(ctx.books / "验收记录.jsonl", {"event": B.EVENT, "task_id": "cross26.00.2016"})
    return ctx


def launch(ctx):
    predecessor = B.read(ctx.cwd / "unsigned.json")[1]["pair_slot"]["predecessor"]
    fields = {"scope": B.SCOPE, "segment": B.SEGMENT, "issuer_chat": B.ISSUER, "shared_lock": B.lock_identity(ctx.lock),
              "daily_month": {"refs": {"same_inode_release": predecessor["paired_release"],
                                        "adoption": predecessor["paired_formal"]}}}
    pre = publish(ctx.board / "READY_PREFLIGHT.json", {"source": "OWN_SUBPROCESS_WAIT", "actual_exit": 0, "at": now(),
        "result": {"status": "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR", "slot_fields": fields},
        "argv": [str(ctx.native), "-I", "-B", str(ctx.cross / "managed.py"), "preflight"]})
    slot = publish(ctx.slot, fields | {"start_at": now(), "end_at": "2099-01-01T00:00:00+00:00"})
    publish(ctx.board / "CLAIM.json", {"slot": slot, "preflight": pre, "issued_at": now()})
    cmd = [str(ctx.native), "-I", "-B", str(ctx.cross / "managed.py"), "native-child", slot["sha256"]]
    ctx.attempt.mkdir()
    out, err = ctx.attempt / "native.stdout", ctx.attempt / "native.stderr"
    with out.open("xb") as stdout, err.open("xb") as stderr, subprocess.Popen(cmd, stdout=stdout, stderr=stderr) as child:
        launched = publish(ctx.attempt / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": B.SCOPE,
            "segment": B.SEGMENT, "argv": cmd, "slot": slot, "pid": child.pid,
            "identity": [child.pid, "fixture-supervised-parent"], "at": now()})
        code = child.wait(timeout=6)
    wait = publish(ctx.attempt / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "scope": B.SCOPE, "segment": B.SEGMENT,
        "at": now(), "launch": launched, "pid": child.pid, "native_exit": code,
        "stdout": B.pin_bytes(out)[0], "stderr": B.pin_bytes(err)[0]})
    return wait, code


def seal(ctx, wait, corrupt_inode=False):
    result_ref, result = B.read(ctx.attempt / "RESULT.json")
    with ctx.lock.open("rb") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        inode = B.lock_identity(ctx.lock)
        ref = os.fstat(lease.fileno())
        assert (ref.st_dev, ref.st_ino) == (inode["device"], inode["inode"])
        at = now()
    if corrupt_inode:
        inode["inode"] += 1
    release = publish(ctx.attempt / "SAME_INODE_RELEASE.json", inode | {
        "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
        "acquired_at": at, "closed_at": now(), "scope": B.SCOPE, "segment": B.SEGMENT, "parent_wait": wait,
        "completion": result["completion"], "result": result_ref,
    })
    terminal = {k: result[k] for k in ("scope", "segment", "keys", "fixed_HELD_samples",
                                       "full_bucket_year", "formal_credit", "completion", "native_phases")} | {
                    "status": B.CLOSED, "result": result_ref, "native_wait": wait, "same_inode_release": release}
    terminal_ref = publish(ctx.attempt / "NATIVE_TERMINAL_READBACK.json", terminal)
    return publish(ctx.final, terminal | {"native_terminal_readback": terminal_ref})


def private_preview(path, seconds):
    context = test_context(path)
    B.read_guard()
    row, code = B.observe(context, seconds)
    print(json.dumps(row, sort_keys=True))
    return code


def observe(ctx, seconds=0):
    commands = [sys.executable, "-I", "-B", str(Path(__file__)), "__fixture_preview", str(ctx.cwd), str(seconds)]
    with subprocess.Popen(commands, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        out, err = child.communicate(timeout=6)
    assert not err, err
    return child.returncode, json.loads(out), child.pid, out


def record(resources, name, ctx, expected, rc, *, seconds=0):
    actual, row, pid, out = observe(ctx, seconds)
    assert actual == rc and (row.get("reason") == expected or row["status"] == expected), row
    if actual:
        assert "coordinates" not in row
    resources[name] = {"supervised_preview_pid": pid, "actual_exit": actual, "receipt": row}
    return out


def main():
    evidence = Path(tempfile.mkdtemp(prefix="private-bridge-", dir=HOME))
    resources = {}
    ctx = setup(evidence / "success")
    record(resources, "no_previous_parent_bounded_watch", ctx, "WAIT_ACTUAL_CROSS2017_NATIVE_PARENT", 75, seconds=.2)
    wait, code = launch(ctx)
    assert code == 0, (ctx.attempt / "native.stderr").read_text()
    record(resources, "actual_parent_zero_awaits_release", ctx, "WAIT_CROSS2017_FINAL_READBACK_AND_SAME_INODE_RELEASE", 75)
    seal(ctx, wait)
    ok = "TECH265_COORDINATES_READY_AFTER_CROSS2017_SEGMENT"
    first = record(resources, "actual_parent_and_AB_with_private_inode_release", ctx, ok, 0)
    repeat = record(resources, "unchanged_bridge_replay", ctx, ok, 0)
    assert first == repeat
    assert resources["actual_parent_and_AB_with_private_inode_release"]["receipt"]["cross2017"]["phase_exits"] == {"A": 0, "B": 0}
    assert not ctx.pair_slot.exists() and not ctx.order.exists()
    ctx.pair_slot.parent.mkdir()
    record(resources, "existing_pair_attempt_preserved", ctx, "EXISTING_ORIGINAL_PAIR_OR_2011_ATTEMPT_PRESERVED", 1)
    tamper = setup(evidence / "tampered-B")
    tampered_wait, code = launch(tamper)
    assert code == 0, (tamper.attempt / "native.stderr").read_text()
    seal(tamper, tampered_wait)
    p = tamper.attempt / "native" / B.TASK / "check.exit.json"
    original = json.loads(p.read_bytes())
    p.write_text(json.dumps(original | {"reason": "fixture tamper"}))
    p.with_name("prior-check.exit.json").write_text(json.dumps(original))
    record(resources, "tampered_B_wait", tamper, "SEALED_EVIDENCE_DRIFT:" + str(p), 1)
    formal = setup(evidence / "formal-pair-consistency")
    wait, code = launch(formal)
    assert code == 0, (formal.attempt / "native.stderr").read_text()
    seal(formal, wait)
    state_rows = {B.AXIS: {"accepted_scopes": ["cross26.00.2016", B.SCOPE]}}
    (formal.books / "阶段进度百分比_当前.json").write_text(json.dumps(state_rows))
    record(resources, "one_sided_formal_update", formal, "WAIT_ATOMIC_CROSS_FORMAL_INDEX_AND_EVENTS", 75)
    completion_ref = B.pin_bytes(formal.owner / "COMPLETED.json")[0]
    formal_receipt = publish(formal.cross.parents[1] / "whole-2017-private/ROOT_ACCEPTANCE.json", {
        "scope": B.SCOPE, "issuer_chat": B.ISSUER, "at": now(), "states": {"HELD": 247442}, "keys": 247442,
        "all_keys_independent_arithmetic": False, "efficacy_authorized": False, "prespecified_state_samples": 312,
        "finite_arithmetic_sample_cases": 0, "segment_completions": [completion_ref],
    })
    event = {"event": B.EVENT, "task_id": B.SCOPE, "at": now(), "keys": 247442, "slots": [B.SCOPE], "samples": 312,
             "states": {"HELD": 247442}, "finite_arithmetic_samples": 0, "effects": False, "efficacy_authorized": False,
             "evidence": formal_receipt}
    with (formal.books / "验收记录.jsonl").open("a") as log:
        log.write("\n" + json.dumps(event))
    record(resources, "later_whole_bucket_event_drives_slot_floor", formal, ok, 0)
    accepted = resources["later_whole_bucket_event_drives_slot_floor"]["receipt"]
    assert accepted["earliest_slot_start"] == event["at"]
    assert accepted["cross2017"]["acceptance"]["full_bucket_year_formally_accepted"]
    assert not accepted["signed"] and accepted["formal_credit"] == 0
    failure = setup(evidence / "A-failure", a=17)
    wait, code = launch(failure)
    assert code == 17, (failure.attempt / "native.stderr").read_text()
    assert not (failure.attempt / "native" / B.TASK / "check.launch.json").exists()
    record(resources, "actual_A_exit_17_and_no_B", failure, "ACTUAL_CROSS_NATIVE_PARENT_FAILED", 1)
    assert resources["actual_A_exit_17_and_no_B"]["receipt"]["actual_exit"] == 17
    wrong = setup(evidence / "wrong-inode")
    wait, code = launch(wrong)
    assert code == 0, (wrong.attempt / "native.stderr").read_text()
    seal(wrong, wait, corrupt_inode=True)
    record(resources, "mismatched_private_inode", wrong, "EXACT_CROSS_TERMINAL_RESULT_AND_SAME_INODE_RELEASE_REQUIRED", 1)
    publish(evidence / "PRIVATE_VERIFICATION.json", {"status": "FIXTURE_ACTUAL_PROCESS_WAIT_AND_REPLAY_PASSED",
        "cases": resources, "replay_bytes_equal": True, "fixture_root": str(evidence),
        "production_started": False, "production_lock_opened": False, "signed": False, "formal_credit": 0})
    print(evidence / "PRIVATE_VERIFICATION.json")


if __name__ == "__main__":
    if sys.argv[1:2] == ["__fixture_preview"]:
        raise SystemExit(private_preview(Path(sys.argv[2]), float(sys.argv[3])))
    main()
