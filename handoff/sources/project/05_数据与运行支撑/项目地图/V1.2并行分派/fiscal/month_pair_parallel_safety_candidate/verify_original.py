"""Reproduce the blockers using frozen functions and live attempt metadata only."""

import ast
from contextlib import contextmanager
from datetime import datetime
import fcntl
from hashlib import sha256
from importlib.machinery import SourceFileLoader
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time

HERE = Path(__file__).resolve().parent
FAMILY = HERE.parent / "after_fiscal142_next_frozen_candidate"
ATTEMPT = FAMILY / "managed_candidate/attempt-001"
RUN = ATTEMPT / "run-001"
OUT = RUN / "output"
NEXT = HERE.parent / "after_fiscal144_next_frozen_candidate/controller_readonly_001/ACTUAL_PREFLIGHT.json"
STAGE_SHA = "de83f83c55005ab7e59d9afd636843ad2e80908ca911662117212c35baa21336"
D96_SHA = "41e1d692fd451a879ae85aa2b212c6d6cde46c58bc0729b7c98cb5558f928ef1"


def read(path, expected=None):
    assert path.resolve() == path and path.suffix in {".json", ".py", ".jsonl"}, path
    raw = path.read_bytes()
    actual = dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())
    assert expected is None or expected in (actual, actual["sha256"]), path
    return actual, raw


def doc(path, expected=None):
    ref, raw = read(path, expected)
    return ref, json.loads(raw)


def bound(ref):
    return doc(Path(ref["path"]), ref)[1]


def definitions(ref, names, namespace):
    path = Path(ref["path"])
    _, raw = read(path, ref)
    body = [n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name in names]
    assert {n.name for n in body} == set(names)
    exec(compile(ast.Module(body, type_ignores=[]), str(path), "exec"), namespace)
    return tuple(namespace[name] for name in names)


def rejection(call):
    try:
        call()
    except (ValueError, AssertionError) as error:
        return str(error)
    raise AssertionError("frozen guard unexpectedly allowed the call")


def package(stage):
    """Follow D111 and D109's actual source pins to the legacy loader."""
    original = bound(stage["source_preflight"])["verified_original_inputs"]
    batch = bound(bound(original["A_scope"])["manifest"])["members"]["batch.py"]
    assert batch == original["A_frozen_entry"]
    old = bound(bound(stage["metadata_inputs"]["D109"])["manifest"])["members"]["unified_month.py"]
    base = Path(batch["path"]).parent.parent
    d96_ref, d96 = doc(base / "D_财报47余额增长完整月池准备_v96/delivery_manifest.json", D96_SHA)
    d92_plan = bound(d96["dependencies"]["D92_plan"])
    path = base / "D_财报原生版本证据修复_v60/runner.py"
    loader = d92_plan["frozen_code_entry_pins"][str(path)]
    return batch, old, d96_ref, d96["dependencies"]["D92_plan"], loader


def check_scope(stage, next_stage, batch_ref):
    def require(valid, message):
        if not valid:
            raise ValueError(message)

    def factory_forbidden(*_):
        raise RuntimeError("PRE_DATA_FACTORY_BOUNDARY")

    context, = definitions(stage["producer"], ("fiscal_context",),
                           {"require": require, "module": factory_forbidden,
                            "FISCAL": Path("/unused-fiscal-factory")})
    need, batch_scope = definitions(batch_ref, ("need", "batch_scope"),
                                    {"datetime": datetime})
    policy = bound(stage["policy"])
    result = {}
    for record in [stage, next_stage]:
        periods = record["scope"].split(".")[1:]
        assert periods in policy["fiscal_pairs"]
        result[record["scope"]] = {
            "one_month_original_guard": {
                period: rejection(lambda: context(policy, [period], execution=True))
                for period in periods
            },
            "both_months_accepted_by_original_policy_filter": False,
        }
        try:
            context(policy, periods, execution=True)
        except RuntimeError as error:
            assert str(error) == "PRE_DATA_FACTORY_BOUNDARY"
            result[record["scope"]]["both_months_accepted_by_original_policy_filter"] = True
        else:
            raise AssertionError("metadata-only factory fence was not reached")
    first = stage["periods"][0]
    plan = {first: {"decision_at": stage["calendar"][first]["decision_at"]}}
    assert rejection(lambda: batch_scope(plan)) == "D111_EXPLICIT_TWO_ASCENDING_CUTOFFS"
    assert all(set(v["one_month_original_guard"].values()) == {"fiscal_unregistered_scope"}
               for v in result.values())
    return result


def loader_race(loader_ref):
    load, = definitions(loader_ref, ("pure_source_loading",),
                        {"contextmanager": contextmanager, "SourceFileLoader": SourceFileLoader})
    default = SourceFileLoader.get_code
    a_entered, b_entered, a_exited = Event(), Event(), Event()
    observed = {}

    def left():
        with load():
            observed["first_wrapper"] = SourceFileLoader.get_code
            a_entered.set()
            assert b_entered.wait(3)
        a_exited.set()

    def right():
        assert a_entered.wait(3)
        with load():
            observed["second_wrapper"] = SourceFileLoader.get_code
            b_entered.set()
            assert a_exited.wait(3)
            observed["while_second_context_active"] = SourceFileLoader.get_code

    threads = [Thread(target=left), Thread(target=right)]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        assert all(not thread.is_alive() for thread in threads)
        evidence = {
            "two_distinct_wrappers_installed": default is not observed["first_wrapper"]
            and observed["first_wrapper"] is not observed["second_wrapper"],
            "first_exit_removed_active_second_wrapper": observed["while_second_context_active"] is default,
            "second_exit_left_first_wrapper_installed": SourceFileLoader.get_code is observed["first_wrapper"],
        }
        assert all(evidence.values())
        return evidence
    finally:
        SourceFileLoader.get_code = default


def wait_for(path):
    deadline = time.monotonic() + 5
    while not path.is_file():
        assert time.monotonic() < deadline, path
        time.sleep(0.01)


def private_worker(scratch, fd, role):
    assert scratch.parent == HERE and scratch.name.startswith("private-atomic-")
    assert role in ("first", "second")
    stage = doc(ATTEMPT / "STAGING.json", STAGE_SHA)[1]
    batch_ref, *_ = package(stage)
    need, save, atomic_json = definitions(batch_ref, ("need", "save", "atomic_json"), {"json": json})
    lock = (scratch / "lease").stat()
    inherited = os.fstat(fd)
    assert (lock.st_dev, lock.st_ino) == (inherited.st_dev, inherited.st_ino)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    save(scratch / f"{role}.json", {"pid": os.getpid(), "ppid": os.getppid(), "inode": lock.st_ino,
                                   "device": lock.st_dev})
    wait_for(scratch / "go.json")
    begin, pair = scratch / "attempt.json", scratch / "result.json"
    if role == "first":
        save(begin, {"worker": role})
        atomic_json(pair, {"producer": role})
        save(scratch / "first-done.json", {"exit": 0})
        return 0
    wait_for(scratch / "first-done.json")
    try:
        save(begin, {"worker": role})
    except FileExistsError:
        marker_rejected = True
    else:
        raise AssertionError("second writer overwrote attempt marker")
    second = rejection(lambda: atomic_json(pair, {"producer": role}))
    assert second == "D111_EXCLUSIVE_CONTROL_COMMIT" and doc(pair)[1] == {"producer": "first"}
    save(scratch / "collision.json", {"attempt_marker_second_writer_rejected": marker_rejected,
                                      "result_second_writer_rejected": second, "first_result_retained": True})
    return 19


def control_collision():
    with TemporaryDirectory(dir=HERE, prefix="private-atomic-") as scratch:
        scratch = Path(scratch)
        lease_path = scratch / "lease"
        workers = {}
        with lease_path.open("xb") as lease:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                for role in ("first", "second"):
                    workers[role] = subprocess.Popen(
                        [sys.executable, "-I", "-B", __file__, "--private-worker", str(scratch),
                         str(lease.fileno()), role],
                        pass_fds=(lease.fileno(),),
                    )
                observations = {}
                for role, worker in workers.items():
                    receipt = scratch / f"{role}.json"
                    wait_for(receipt)
                    item = doc(receipt)[1]
                    assert (item["pid"], item["ppid"]) == (worker.pid, os.getpid())
                    assert worker.poll() is None
                    observations[role] = item
                st = os.fstat(lease.fileno())
                assert {(item["device"], item["inode"]) for item in observations.values()} == {
                    (st.st_dev, st.st_ino)}
                with lease_path.open("rb") as outsider:
                    try:
                        fcntl.flock(outsider.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        outside_blocked = True
                    else:
                        raise AssertionError("outside descriptor unexpectedly acquired the private lock")
                (scratch / "go.json").touch(exist_ok=False)
                exits = {role: worker.wait(timeout=5) for role, worker in workers.items()}
                assert exits == {"first": 0, "second": 19}
            finally:
                for worker in workers.values():
                    if worker.poll() is None:
                        worker.kill()
                    worker.wait(timeout=5)
        with lease_path.open("rb") as outsider:
            fcntl.flock(outsider.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert os.fstat(outsider.fileno()).st_ino == st.st_ino
        return doc(scratch / "collision.json")[1] | {
            "two_actual_children_active_on_same_inherited_private_inode": observations,
            "outside_descriptor_blocked": outside_blocked,
            "private_exits": exits, "same_private_inode_reacquired_after_both_and_parent_closed": True,
        }


def control_trace(stage):
    launch_ref, launch = doc(RUN / "compute.launch.json")
    identity_ref, identity = doc(RUN / "compute.identity.json")
    attempt_ref, attempt = doc(OUT / "attempt.json")
    assert launch["pid"] == identity["pid"] == attempt["pid"]
    assert (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (
        stage["shared_lock"]["device"], stage["shared_lock"]["inode"])
    ledger_ref, raw = read(OUT / "ledger.jsonl")
    lines = raw.split(b"\n")[:-1]
    events = [json.loads(line) for line in lines if line]
    wanted = {p["path"]: p for p in stage["prepared_manifest"]}
    started = [e for e in events if e["event"] == "PREPARED_STARTED"]
    ended = [e for e in events if e["event"] == "PREPARED_RETURNED"]
    assert len(started) == len(ended) == len(wanted) == 709
    assert {e["path"]: e["bytes"] for e in started} == {p: v["bytes"] for p, v in wanted.items()}
    assert {e["path"]: {k: e[k] for k in ("path", "bytes", "sha256")} for e in ended} == wanted
    setup = [e for e in events if e["event"] == "SHARED_PROVIDER_COMMITTED_IN_MEMORY"]
    assert len(setup) == 1 and setup[0]["bytes"] == sum(p["bytes"] for p in wanted.values()) == 350760923
    assert events[0]["threads"] == [stage["caps"]["threads"]] * 2
    first, second = stage["periods"]
    first_committed = events.index({"event": "MONTH_COMMITTED", "period": first,
                                    "keys": stage["calendar"][first]["keys"], "buckets": 64})
    second_began = next(i for i, e in enumerate(events)
                        if e["event"] == "BUCKET_STARTED" and e["period"] == second)
    assert first_committed < second_began
    months = {}
    for period in stage["periods"]:
        period_path = OUT / f"commit_{period}.json"
        if not period_path.is_file():
            continue
        ref, receipt = doc(period_path)
        buckets = receipt["buckets"]
        assert receipt["keys"] == stage["calendar"][period]["keys"] == sum(b["keys"] for b in buckets)
        assert len(buckets) == 64 and sum(b["sample_keys"] for b in buckets) == 2916
        for row in buckets:
            commit_ref = row["commit"]
            path = OUT / f"period={period}/bucket={row['bucket']:02d}/commit.json"
            _, commit = doc(path, commit_ref)
            assert (commit["period"], commit["decision_at"], commit["keys"], commit["samples"],
                    commit["typed_rows_sha256"]) == (period, stage["calendar"][period]["decision_at"], row["keys"],
                                                    row["sample_keys"], row["typed_rows_sha256"])
        months[period] = {"ref": ref, "buckets": len(buckets), "keys": receipt["keys"],
                          "fixed_sample_keys_structurally_present": sum(b["sample_keys"] for b in buckets)}
    assert first in months
    process = subprocess.run(["/bin/ps", "-p", f"{identity['ppid']},{identity['pid']}",
                              "-o", "pid=,ppid=,etime=,rss="], check=False, text=True, capture_output=True)
    return {"ledger": ledger_ref, "compute_launch": launch_ref, "compute_identity": identity_ref,
            "attempt_marker": attempt_ref, "actual_ps_rss_kib": process.stdout.strip().splitlines(),
            "prepared_reads": len(wanted), "prepared_bytes": setup[0]["bytes"],
            "prepare_observed_rss_bytes": setup[0]["rss_bytes"], "caps": stage["caps"],
            "two_equal_full_providers_rss_sum_projection_bytes": 2 * setup[0]["rss_bytes"],
            "one_a_pid": identity["pid"], "parent_pid": identity["ppid"],
            "first_aggregate_commit_precedes_second_bucket_start": True, "month_commits": months}


def main():
    stage_ref, stage = doc(ATTEMPT / "STAGING.json", STAGE_SHA)
    next_ref, next_stage = doc(NEXT)
    assert next_stage["scope"] == "fiscal162.202201.202202" and next_stage["keys"] == 1056726
    assert next_stage["prespecified_B_samples"] == 5832 and not next_stage["production_started"]
    batch, old, d96, plan, loader = package(stage)
    trace = control_trace(stage)
    scope = check_scope(stage, next_stage, batch)
    result = {
        "status": "ORIGINAL_TWO_A_PARALLEL_REJECTED",
        "observed_at": datetime.now().astimezone().isoformat(),
        "stage": stage_ref, "next_preflight": next_ref,
        "source_pins": {"D111_batch": batch, "D109_writer": old, "D96_manifest": d96,
                        "D92_frozen_plan": plan, "D60_global_loader": loader},
        "controls_only": {"prepared_body_opens": 0, "raw_source_body_opens": 0,
                          "numeric_oracle_body_opens": 0, "production_lock_opened": False,
                          "production_started": False, "formal_changes": 0},
        "original_guards": scope, "original_loader_two_thread_race": loader_race(loader),
        "original_single_writer_control_probe": control_collision(),
        "observed_production_metadata": trace,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--private-worker"] and len(sys.argv) == 5:
        raise SystemExit(private_worker(Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]))
    assert len(sys.argv) == 1
    main()
