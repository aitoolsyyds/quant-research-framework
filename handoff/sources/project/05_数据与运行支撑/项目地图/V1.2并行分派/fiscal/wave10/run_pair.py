"""Freeze and execute only Fiscal162 October/November 2017 after the two directed jobs."""
from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import fcntl
import json
import os
import resource
import shutil
import subprocess
import sys

HOME = Path(__file__).resolve().parent
WAVE8 = HOME.parent / "wave8"
sys.path.insert(0, str(HOME.parent / "wave5"))
import isolated_pair as frozen

frozen.context = cache(frozen.context)
A = frozen.audit
from processes import memory_available

SCOPE = "fiscal162.201710.201711"
PERIODS = ["201710", "201711"]
KEYS = 755082
EXCLUDED = {"fiscal162.201704.201705", "fiscal162.201706.201707", "fiscal162.201708.201709"}
STAGING = HOME / "STAGING.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
CODE = Path(__file__).resolve()
V4 = A.GOAL / "fiscal_future56_post_candidate_v4"
TECH = HOME.parents[1] / "technical/wave6"
MONTH = HOME.parents[1] / "monthly/wave8"
TECH_PID = 64229
MONTH_SCOPE = "month61.29.2018"
MONTH_RUN = MONTH / MONTH_SCOPE


@cache
def collector():
    sys.path.insert(0, str(V4))
    import post
    assert Path(post.__file__).resolve() == V4 / "post.py"
    module = post
    return module


@cache
def frozen_controls():
    policy_pin, policy, factory = frozen.context()
    _, old, _, _, _, handle = factory(policy, PERIODS, execution=True)
    return policy_pin, policy, old, handle


def read_lines(path):
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_bytes().splitlines(keepends=True) if line.endswith(b"\n")]


def live():
    post = collector()
    context, _ = post.T.lc.load()
    base = context["base"]
    official = post.read_ledger(base)
    chosen = [key for key in base["nodes"] if key.startswith("fiscal162.") and
              not set(key.split(".")[1:]).intersection(official["official"])]
    unposted = sorted(set(chosen).difference(EXCLUDED))
    policy_pin, policy, _, _ = frozen_controls()
    upcoming = [k for k in unposted if k.split(".")[1:] in policy["fiscal_pairs"]]
    assert upcoming and upcoming[0] == SCOPE
    assert set(post.mixed.accepted_records(post.T, base, official)) == EXCLUDED
    june_evidence = A.pin(HOME.parent / "formal_201706_201707_acceptance.json")
    june = A.read(A.checked(june_evidence))
    source = A.scheduler_capture()
    row = source["tasks"][SCOPE]
    node = base["nodes"][SCOPE]
    assert node["identity"] == row["identity"] and row["state"] == "pending"
    assert row["compute_attempts"] == row["check_attempts"] == 0
    assert row["receipt"] is row["result_identity"] is None
    assert list(node["task"]["command"][6:8]) == [policy_pin["path"], policy_pin["sha256"]]
    canonical_output = Path(node["task"]["outputs"][0])
    canonical_attempts = A.LIVE / "attempts" / SCOPE
    assert not canonical_output.exists() and not canonical_attempts.exists()
    held = A.read(HOME.parent / "wave5/LIVE_READBACK.json")
    identity, row_state = held["original_owner"], held["observed_process_members"]
    old_members = {str(k): v for k, v in A.ps_members({54806, 67237, 67240}).items()}
    assert row_state == old_members
    assert A.process_identity(identity["pid"]) == (identity["pgid"], identity["start_identity"])
    for captured in held["active_scope_cache"].values():
        p = captured["worker"]
        assert A.process_identity(p["pid"]) == (p["pgid"], p["start_identity"])
    assert {id_ for id_, entry in source["tasks"].items() if entry["state"] in ("running", "checking")} == {
        A.APR, A.JUN
    }
    assert all(source["tasks"][k] == held["active_scope_cache"][k]["row"] for k in (A.APR, A.JUN))
    assert june["status"] == "FORMAL_FISCAL_JUNE_JULY_ACCEPTED" and june["duplicate_additions"] == 0
    excluded = {k: official["index"]["pairs"][k]["recovery"]["independent_recovery_identity"] for k in EXCLUDED}
    return dict(official_months=len(official["official"]), official_keys=sum(official["official"].values()),
                fiscal_index=A.pin(A.CTL / post.L.INDEX), previously_accepted=excluded, june_post=june_evidence,
                task_identity=row["identity"], original_state=row["state"], original_attempts=0,
                original_receipt=None, old_processes=old_members, old_sqlite_pause_setting=source["paused"],
                existing_scheduler_product=False, original_product_path=str(canonical_output),
                original_attempt_path=str(canonical_attempts), earliest_frozen_candidates=upcoming[:5])


def stage():
    policy, _, old, handle = frozen_controls()
    plan = handle["calculation_plan"]
    expected = {}
    for period in PERIODS:
        ready = handle["independent_ready"][period]
        record = A.read(A.checked(ready))["months"][period]
        assert record["keys"] == 2916 and record["source_count"] == 162 and record["native_count"] == 18
        assert record["decision_at"] == plan["months"][period]["decision_at"]
        oracle = record["expected_rows"]
        body = Path(oracle["path"])
        # Stage validates approved metadata and sizing without opening an oracle numeric body.
        assert body.is_relative_to(A.ROOT) and body.resolve() == body and body.stat().st_size == oracle["bytes"]
        expected[period] = {"ready": ready, "expected_rows": oracle}
    prepared = plan["prepared"]
    assert len(prepared) == len({p["path"] for p in prepared}) == 709
    assert sum(p["bytes"] for p in prepared) == plan["read_once_prepared_bytes"] == 350760923
    for item in prepared:
        path = Path(item["path"])
        assert path.is_relative_to(A.ROOT) and path.resolve() == path and path.stat().st_size == item["bytes"]
    assert plan["month_keys"] == KEYS
    native_ref = A.pin(A.QUEUE / f"{SCOPE}.preflight.log")
    native = A.read(A.checked(native_ref))
    assert native["keys"] == KEYS and native["periods"] == PERIODS and native["numeric_body_opens"] == 0
    assert native["ready"] == handle["independent_ready"]
    proof = live()
    return dict(at=A.now(), scope=SCOPE, periods=PERIODS, eligible_route="FRESH_FROZEN_INPUT_SINGLE_PASS",
                native_preflight=native_ref, policy=policy, implementation=A.pin(CODE),
                producer=A.pin(frozen.ADAPTER / "entry.py"), wrapper=A.pin(frozen.VERSIONED / "versioned.py"),
                independent_adapter=A.pin(frozen.ADAPTER / "check_fiscal.py"),
                comparator=frozen_controls()[1]["adapter_controls"]["fiscal_comparator"],
                expected_keys=KEYS, expected_samples=5832,
                calendar={p: {"decision_at": plan["months"][p]["decision_at"],
                              "keys": plan["months"][p]["total_keys"]} for p in PERIODS},
                prepared_manifest=prepared, metadata_inputs=plan["inputs"], expected=expected, caps=old.CAPS,
                planned_io=dict(prepared_files=709, prepared_bytes=350760923, raw_source_reads=0,
                                oracle_numeric_reads_in_compute=0, staging_numeric_body_reads=0),
                baseline=proof,
                prerequisite_paths={"technical_trace": str(TECH / "TRIALS.jsonl"),
                                    "monthly_verification": str(MONTH_RUN / "VERIFIED.json")},
                formal_write=False)


def admitted(sha):
    pin = A.pin(STAGING)
    assert pin["sha256"] == sha
    saved = A.read(STAGING)
    fresh = stage()
    assert {k: v for k, v in fresh.items() if k not in {"at", "baseline"}} == {
        k: v for k, v in saved.items() if k not in {"at", "baseline"}
    }
    for field in ("previously_accepted", "task_identity", "old_processes"):
        assert fresh["baseline"][field] == saved["baseline"][field]
    return saved, fresh["baseline"]


def prerequisites():
    trace = TECH / "TRIALS.jsonl"
    tech_rows = read_lines(trace)
    acquired = [r for r in tech_rows if r["event"] == "LOCK_ACQUIRED" and r.get("pid") == TECH_PID]
    assert len(acquired) <= 1
    exits = [r for r in tech_rows if r["event"] == "LEAVING_LOCK_CONTEXT"]
    tech_complete = len(acquired) == 1 and len(exits) == 1 and any(
        r["event"] == "ALL_READ_BACK" for r in tech_rows
    ) and not any(r["event"] == "ERROR" for r in tech_rows)
    month_verified = MONTH_RUN / "VERIFIED.json"
    activity = MONTH / "ACTIVITY.jsonl"
    monthly_acquired = [r for r in read_lines(activity) if r["event"] == "SHARED_HEAVY_LOCK_ACQUIRED"
                        and r["scope"] == MONTH_SCOPE]
    facts = dict(ready=False, tech_pid=TECH_PID, technical_acquired=acquired[-1] if acquired else None,
                 technical_completed=tech_complete, monthly_lock_observed=monthly_acquired[-1] if monthly_acquired else None,
                 monthly_verified=month_verified.is_file(),
                 technical_alive=A.process_identity(TECH_PID) is not None,
                 technical_error=any(r["event"] == "ERROR" for r in tech_rows))
    if not (tech_complete and monthly_acquired and month_verified.is_file()):
        return facts
    lock = A.HEAVY.stat()
    assert A.process_identity(TECH_PID) != tuple(acquired[0]["identity"])
    assert {r["native"] for r in tech_rows if r["event"] == "CANDIDATE_READBACK"} == {123971, 124483}
    for row in [x for x in tech_rows if x["event"] == "CANDIDATE_READBACK"]:
        report = A.read(A.checked(row["evidence"]))
        assert report["record"]["native"] == row["native"] and report["record"]["keys"] == 79632
    starter = monthly_acquired[-1]
    from datetime import datetime
    assert datetime.fromisoformat(starter["at"]) >= datetime.fromisoformat(exits[0]["at"])
    assert all((r["device"],r["inode"]) == (lock.st_dev, lock.st_ino) for r in (starter, acquired[0]))
    month = A.read(month_verified)
    assert month["scope"] == MONTH_SCOPE and month["status"] == "PASS"
    assert month["B_summary"]["full_keys"] == 22631 and month["B_summary"]["sample_keys"] == 1464
    assert month["B_summary"]["differences"] == {"structure": 0, "sample": 0}
    for key in ("B_receipt", "B_report", "year_readset"):
        A.checked(month[key])
    return facts | {"ready": True, "technical_trace": A.pin(trace), "monthly_verification": A.pin(month_verified),
                    "monthly_activity": A.pin(activity)}


@cache
def previous_launcher():
    path = WAVE8 / "run_pair.py"
    assert A.pin(path)["sha256"] == "fe584999cdb80f44150e7a3c82722c7da615ac2b55267c75e4a9632e8d1a2a2e"
    spec = spec_from_file_location("_fiscal_wave8_launcher", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    # Reuse the previously verified wait and immutable launch receipt implementation.
    module.RUN, module.CODE = RUN, CODE
    return module.launch


def check(saved):
    import pyarrow as pa
    _, policy, _, controls = frozen_controls()
    terminal, attempt, ready = [A.read(path) for path in
        (RUN / "compute.exit.json", OUT / "attempt.json", OUT / "RESULT_READY.json")]
    assert terminal["exit_code"] == 0 and terminal["pid"] == attempt["pid"]
    body = A.read(A.checked(ready["result"]))
    assert ready["native_scope"] == SCOPE and attempt["plan"] == attempt["release"] == ready["policy"] == saved["policy"]
    assert body["keys"] == KEYS and body["original_inputs"] == body["independent_answer_reads"] == 0
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    from check_fiscal import comparator, compare_month
    kernel = comparator(policy)
    results = {}
    for p in PERIODS:
        expected = saved["expected"][p]
        A.checked(expected["expected_rows"])
        manifest = ready["commits"][p]
        assert not manifest["pending"] and not manifest["uncommitted"] and len(manifest["commits"]) == 64
        results[p] = compare_month(kernel, p, OUT / f"period={p}", controls["calculation_plan"]["months"][p],
                                   expected["ready"], {int(k): v for k, v in manifest["commits"].items()})
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    assert rss <= 2 * 2**30
    A.save(RUN / "independent_comparison.json", dict(at=A.now(), scope=SCOPE, pid=os.getpid(),
           results=results, policy=saved["policy"], code=saved["comparator"], result=ready["result"],
           ready=A.pin(OUT / "RESULT_READY.json"), expected=saved["expected"], peak_rss_bytes=rss,
           official_posted=False, all_keys_independent_arithmetic=False))


def child(phase, fd, sha):
    lock, real = os.fstat(fd), A.HEAVY.stat()
    assert (lock.st_dev, lock.st_ino) == (real.st_dev, real.st_ino)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    current = A.process_identity(os.getpid())
    assert current and current[0] == os.getpgid(0)
    A.save(RUN / f"{phase}.identity.json", dict(at=A.now(), pid=os.getpid(), ppid=os.getppid(),
           pgid=current[0], start_identity=current[1], inherited_lock_device=lock.st_dev,
           inherited_lock_inode=lock.st_ino, staged_sha256=sha))
    saved, _ = admitted(sha)
    if phase == "compute":
        ref, policy, _, _ = frozen_controls()
        frozen.ORIGINAL.fiscal_run(ref, policy, SCOPE, OUT)
    else:
        assert phase == "check"
        check(saved)


def run(sha):
    blockers = prerequisites()
    if not blockers["ready"]:
        print(json.dumps(blockers, ensure_ascii=False))
        return 75
    with A.HEAVY.open("rb") as shared:
        try:
            fcntl.flock(shared.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        lock, real = os.fstat(shared.fileno()), A.HEAVY.stat()
        assert (lock.st_dev, lock.st_ino) == (real.st_dev, real.st_ino)
        source = prerequisites()
        assert source["ready"]
        saved, baseline = admitted(sha)
        assert not RUN.exists()
        assert memory_available() >= saved["caps"]["rss_bytes"]
        assert shutil.disk_usage(HOME).free >= saved["caps"]["disk_reserve_bytes"] + saved["caps"]["output_bytes"]
        RUN.mkdir()
        A.save(RUN / "admission.json", dict(at=A.now(), code=A.pin(CODE), staged=A.pin(STAGING), readback=baseline,
               lock_device=lock.st_dev, lock_inode=lock.st_ino, predecessors=source))
        launch = previous_launcher()
        for phase in ("compute", "check"):
            if launch(phase, shared, sha):
                return 1
        A.save(RUN / "final_live_readback.json", admitted(sha)[1])
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["stage"]:
            A.save(STAGING, stage())
            print(json.dumps(A.pin(STAGING), ensure_ascii=False))
        case ["queue"]:
            print(json.dumps(prerequisites(), ensure_ascii=False))
        case ["run", sha]:
            sys.exit(run(sha))
        case ["child", phase, fd, sha]:
            child(phase, int(fd), sha)
        case _:
            sys.exit("run_pair.py stage | queue | run <STAGING_SHA>")
