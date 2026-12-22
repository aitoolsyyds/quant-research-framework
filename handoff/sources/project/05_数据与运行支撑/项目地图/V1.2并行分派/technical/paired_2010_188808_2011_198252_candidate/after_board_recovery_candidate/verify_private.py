"""Actual private Cross parents, both orders, inherited private FD and the new worker import."""
from datetime import datetime, timedelta, timezone
import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pair as P

X = P.L11._X
old_fixture = HERE.parent / "after_cross2017_bridge_candidate/verify_private.py"


def load_fixture():
    spec = spec_from_file_location("_previous_cross_private_generators", old_fixture)
    fixture = module_from_spec(spec)
    spec.loader.exec_module(fixture)
    fixture.B = X.B
    return fixture


def isolated_run(argv, *, env=None, descriptor=None):
    fds = () if descriptor is None else (descriptor,)
    with subprocess.Popen(argv, env=env, pass_fds=fds, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        out, err = proc.communicate(timeout=10)
    return {"argv": argv, "pid": proc.pid, "actual_exit": proc.returncode, "stdout": out, "stderr": err}


def predecessor_test(root):
    f = load_fixture()
    phase = f.setup(root / "source-recovery-cross")
    daily = f.B.read(phase.cwd / "unsigned.json")[1]["pair_slot"]["predecessor"]
    cases = []

    def bind(value=daily):
        with patch.object(X, "CrossReadback", return_value=phase), patch.object(X, "CROSS_SOURCES", phase.sources),                 patch.object(X.B, "LOCK", phase.lock):
            return X.bind_predecessor(value)

    def reject(label, run, exception, reason):
        try:
            run()
        except exception as error:
            assert str(error) == reason, (label, str(error))
            cases.append({"case": label, "rejected": reason})
        else:
            raise AssertionError(label)

    reject("missing_actual_cross_parent", bind, X.Pending, "WAIT_ACTUAL_CROSS2017_NATIVE_PARENT")
    parent, code = f.launch(phase)
    assert code == 0
    reject("zero_parent_without_release", bind, X.Pending, "WAIT_CROSS2017_FINAL_READBACK_AND_SAME_INODE_RELEASE")
    f.seal(phase, parent)
    bound = bind()
    assert bound == bind() and bound["daily_month_formal_at"] == daily["formal_at"]
    cross = bound["cross2017"]
    assert (cross["keys"], cross["fixed_HELD_samples"], cross["full_bucket_year"]) == (16484, 46, False)
    assert cross["phase_exits"] == {"A": 0, "B": 0}
    assert bound["formal_at"] == cross["closed_at"] and bound["lease"] == daily["lease"]
    reject("daily_month_formal_pin_wrong", lambda: bind(daily | {"paired_formal": daily["paired_formal"] | {"sha256": "0" * 64}}),
           X.B.Rejected, "TECH265_MUST_FOLLOW_THE_SAME_NEW_DAILY_MONTH_AND_CROSS_CHAIN")
    reject("original_inode_wrong", lambda: bind(daily | {"lease": daily["lease"] | {"inode": daily["lease"]["inode"] + 1}}),
           X.B.Rejected, "EXACT_NEW_DAILY_MONTH_AND_CROSS_SHARED_INODE_REQUIRED")
    failure = f.setup(root / "private-cross-A-failure", a=17)
    fail_wait, fail_rc = f.launch(failure)
    assert fail_rc == 17 and not (failure.attempt / "native" / X.B.TASK / "check.launch.json").exists()
    failed_day = f.B.read(failure.cwd / "unsigned.json")[1]["pair_slot"]["predecessor"]
    with patch.object(X, "CrossReadback", return_value=failure), patch.object(X, "CROSS_SOURCES", failure.sources),             patch.object(X.B, "LOCK", failure.lock):
        reject("actual_cross_A_fails_no_B", lambda: X.bind_predecessor(failed_day),
               X.B.Rejected, "ACTUAL_CROSS_NATIVE_PARENT_FAILED")
    return f, phase, bound, cases, fail_wait


def slot_test(root, fixture, phase, evidence):
    pair_home = root / "private-pair-orders"
    lane_home = root / "private-2011-orders"
    private_issuer = "only-private-fixture-controller"
    with patch.multiple(P, HERE=pair_home, T11=lane_home, LOCK=phase.lock),             patch.object(P.L11, "HERE", lane_home), patch.object(P.L11, "predecessor", return_value=evidence),             patch.object(P.L11.original, "ISSUER", private_issuer), patch.dict(os.environ, {"CODEX_THREAD_ID": private_issuer}):
        name = "attempt-001"
        fields = P.fields(name)
        lane = P.L11.order_contract(name)
        assert fields["predecessor"] == lane["predecessor"] == evidence
        assert fields["issuer"] == lane["binding"]["issuer"] == private_issuer
        now = datetime.now(timezone.utc)
        start = now - timedelta(minutes=2)
        bad_window = {"start_at": start.isoformat(), "end_at": (start + timedelta(minutes=10)).isoformat()}
        future_window = {"start_at": evidence["formal_at"],
                         "end_at": (datetime.fromisoformat(evidence["formal_at"]) + timedelta(minutes=10)).isoformat()}
        order = lane_home / name / "ORDER.json"
        slot = pair_home / name / "SLOT.json"
        wrong = fixture.publish(order, lane | bad_window)
        bad = fixture.publish(slot, fields | bad_window | {"lane11_order": wrong})
        try:
            P.slot(name, bad["sha256"])
        except ValueError as e:
            assert str(e) == "SIGNED_COMMON_SCOPE_WINDOW_OR_2011_ORDER_CHANGED"
        else:
            raise AssertionError("pre-Cross window accepted")
        order.rename(order.with_name("BAD_ORDER.json"))
        slot.rename(slot.with_name("BAD_SLOT.json"))
        valid = fixture.publish(order, lane | future_window)
        ref = fixture.publish(slot, fields | future_window | {"lane11_order": valid})
        with phase.lock.open("rb") as private_lock:
            fcntl.flock(private_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert P.slot(name, ref["sha256"], private_lock.fileno())[0] == ref
        assert P.slot(name, ref["sha256"])[1]["predecessor"] == lane["predecessor"]
    return {"fixture_only": True, "both_orders_bind_same_cross": True, "rejected_window_before_cross": True,
            "valid_private_slot": ref, "private_order": valid}


def worker_test(root):
    lane = root / "private-worker-shim"
    lane.mkdir()
    (lane / "future.py").symlink_to(HERE / "lane2011/future.py")
    home = lane / "attempt-001/2011-198252"
    home.parent.mkdir()
    lock = root / "private-worker.lease"
    lock.touch()
    seen = []

    def run_phase(owner, expiry):
        def phase(lease, role, task):
            env = os.environ | {"V12_PRICE265_SHARED_LOCK_FD": str(lease.fileno()),
                                "CODEX_THREAD_ID": "only-private-worker-proxy",
                                "PRICE265_2011_198252_ORDER_SHA": "0" * 64}
            result = isolated_run([sys.executable, "-I", "-B", str(owner / "recover.py"), role, task],
                                  env=env, descriptor=lease.fileno())
            assert result["actual_exit"] == 1 and "ORIGINAL_COORDINATOR_ONLY" in result["stderr"], result
            assert (lane / "future.py").resolve() == HERE / "lane2011/future.py"
            seen.append(result | {"role": role, "task": task})
            raise ValueError("EXPECTED_ACTUAL_PRIVATE_WORKER_REFUSAL")
        return phase

    orig = P.L11.original.supervise_lane
    scope = orig.__globals__ | {"HERE": lane, "LOCK": lock, "ISSUER": "only-private-worker-proxy",
                                 "expected_contract": lambda year: ({"max_minutes": 30}, {
                                     "native": 198252, "scope": "tech265.44.2011.198252", "frozen_observation_keys": 79632}),
                                 "check_state": lambda *args, **kw: None, "original_phase": run_phase}
    isolated_supervisor = FunctionType(orig.__code__, scope)
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    with patch.dict(os.environ, {"CODEX_THREAD_ID": "only-private-worker-proxy"}), lock.open("rb") as private_lease:
        try:
            isolated_supervisor(home, "2011", private_lease, start, start + timedelta(minutes=2))
        except ValueError as e:
            assert str(e) == "EXPECTED_ACTUAL_PRIVATE_WORKER_REFUSAL"
        else:
            raise AssertionError("private unauthorized worker accepted")
    wrapper = home / "recover.py"
    source = wrapper.read_text()
    assert f"sys.path.insert(0, {str(lane)!r})" in source and "from future import worker" in source
    assert [(r["role"], r["task"]) for r in seen] == [("compute", "A-001")]
    # Verify the resolved callable even when it is not invoked.
    probe = isolated_run([sys.executable, "-I", "-B", "-c",
        "import sys,pathlib,json;sys.path.insert(0,sys.argv[1]);from future import worker; "
        "print(json.dumps({'file':str(pathlib.Path(sys.modules[worker.__module__].__file__).resolve()),'code':worker.__code__.co_filename,"
        "'phase_home':str(worker.__globals__['original'].HERE)}))", str(lane)])
    info = json.loads(probe["stdout"])
    assert probe["actual_exit"] == 0 and info["file"] == str(HERE / "lane2011/future.py")
    assert info["phase_home"] == str(HERE / "lane2011")
    return {"actual_generated_parent_shim": str(wrapper), "verified_dynamic_import": probe | {"loaded": info},
            "actual_worker_waits": seen, "A_failed_B_unstarted": True}


def main():
    root = Path(mkdtemp(prefix="private-tech-recovery-", dir=HERE))
    fixture, phase, evidence, rejection, fail_wait = predecessor_test(root)
    slots = slot_test(root, fixture, phase, evidence)
    worker = worker_test(root)
    p = root / "VERIFICATION.json"
    with p.open("x") as out:
        json.dump({"status": "PRIVATE_REAL_CROSS_AND_WORKER_ADAPTER_PASSED", "private_root": str(root),
                   "actual_cross_failure_wait": fail_wait, "exact_bound_predecessor": evidence, "refusals": rejection,
                   "slots": slots, "worker": worker, "signed_production": False,
                   "production_started": False, "production_lock_opened": False, "formal_credit": 0}, out, indent=2)
    print(p)


if __name__ == "__main__":
    main()
