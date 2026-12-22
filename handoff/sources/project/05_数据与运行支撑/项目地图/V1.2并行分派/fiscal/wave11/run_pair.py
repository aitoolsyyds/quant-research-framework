"""Freeze and execute only Fiscal162 December 2017/January 2018 after the directed PRICE265 and Cross26 jobs."""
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

SCOPE = "fiscal162.201712.201801"
PERIODS = ["201712", "201801"]
KEYS = 753462
EXCLUDED = {"fiscal162.201704.201705", "fiscal162.201706.201707", "fiscal162.201708.201709", "fiscal162.201710.201711"}
STAGING = HOME / "STAGING.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
CODE = Path(__file__).resolve()
V4 = A.GOAL / "fiscal_future56_post_candidate_v4"
TECH = HOME.parents[1] / "technical/wave7"
CROSS = HOME.parents[1] / "cross26/wave3"
DAILY = HOME.parents[1] / "daily6/wave3"
TECH_PID = 78855
CROSS_PID = 78972
CROSS_SCOPE = "cross26.00.2016.segment.016_024"


@cache
def collector():
    sys.path[:0] = [str(HOME.parent / "wave10"), str(V4)]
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
    import fiscal_recovery_201710 as adopted
    official = adopted.read_ledger(post.T, A.CTL, base)
    chosen = [key for key in base["nodes"] if key.startswith("fiscal162.") and
              not set(key.split(".")[1:]).intersection(official["official"])]
    unposted = sorted(set(chosen).difference(EXCLUDED))
    policy_pin, policy, _, _ = frozen_controls()
    upcoming = [k for k in unposted if k.split(".")[1:] in policy["fiscal_pairs"]]
    assert upcoming and upcoming[0] == SCOPE
    assert set(adopted.accepted_records(post.T, base, official)) == EXCLUDED
    oct_receipt = HOME.parent / "wave10/moderator_acceptance/FORMAL_ACCEPTANCE.json"
    oct_post = A.read(oct_receipt)
    index = A.pin(A.CTL / post.L.INDEX)
    assert oct_post["status"] == "PASS_FISCAL_201710_201711_OFFICIAL" and oct_post["repeat_added"] == 0
    assert oct_post["formal_index"] == index
    assert (len(official["official"]), sum(official["official"].values())) == (96, 36960300)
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
                fiscal_index=index, previously_accepted=excluded, june_post=june_evidence, october_post=A.pin(oct_receipt),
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
                                    "daily_board": str(DAILY / "RESULT.json"),
                                    "cross_segment": str(CROSS / "RESULT.json")},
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
    from datetime import datetime
    lock = A.HEAVY.stat()
    daily_result = DAILY / "RESULT.json"
    daily = A.read(daily_result)
    assert daily["scope_id"] == "other39-daily6.50.2023" and daily["status"] == "PASS"
    assert (DAILY / "board-run.exit").read_text().strip() == "0"
    assert daily["structure"]["checked"] == 72444 and daily["structure"]["differences"] == 0
    assert daily["independent_comparison"]["checked"] == 72 and daily["independent_comparison"]["differences"] == 0
    daily_lock = A.read(A.checked(daily["admission"]))
    assert (daily_lock["device"], daily_lock["inode"]) == (lock.st_dev, lock.st_ino)
    for phase in ("compute", "check"):
        document = A.read(A.checked(daily["native"][phase]["exit"]))
        assert document["native_exit"] == document["supervisor_exit"] == 0

    trace = TECH / "TRIALS.jsonl"
    tech_rows = read_lines(trace)
    acquired = [r for r in tech_rows if r["event"] == "LOCK_ACQUIRED" and r.get("pid") == TECH_PID]
    exiting = [r for r in tech_rows if r["event"] == "LEAVING_LOCK_CONTEXT"]
    assert len(acquired) <= 1 and len(exiting) <= 1
    errors = [r for r in tech_rows if r["event"] == "ERROR"]
    tech_complete = bool(acquired and exiting and not errors and any(r["event"] == "ALL_READ_BACK" for r in tech_rows))
    if acquired:
        assert (acquired[0]["device"], acquired[0]["inode"]) == (lock.st_dev, lock.st_ino)
        assert datetime.fromisoformat(daily["at"]) <= datetime.fromisoformat(acquired[0]["at"])
    if tech_complete:
        expected = {186819, 188803}
        assert {r["native"] for r in tech_rows if r["event"] == "CANDIDATE_READBACK"} == expected
        for native in expected:
            body = A.read(TECH / f"2010_03_{native}/READBACK.json")
            assert body["record"]["native"] == native
            assert body["structure_differences"] == body["numeric_differences"] == 0

    result = CROSS / "RESULT.json"
    facts = dict(ready=False, daily_board_verified=True, technical_owner=TECH_PID,
                 technical_alive=A.process_identity(TECH_PID) is not None,
                 technical_completed=tech_complete, technical_error=bool(errors),
                 technical_acquired=acquired[-1] if acquired else None,
                 cross_owner=CROSS_PID, cross_alive=A.process_identity(CROSS_PID) is not None,
                 cross_reserved_scope=CROSS_SCOPE, cross_completed=result.is_file())
    if not (tech_complete and result.is_file()):
        return facts
    if facts["technical_alive"] or facts["cross_alive"]:
        return facts
    report = A.read(result)
    assert report["task"] == CROSS_SCOPE and report["status"] == "ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"
    evidence = report["evidence"]
    assert evidence["new_keys"] == 15808 and evidence["new_samples"] == 16 and report["formal_ledger_writes"] == 0
    cross_lock = A.read(A.checked(evidence["admission"]))
    assert cross_lock["pid"] == CROSS_PID and cross_lock["scope"] == CROSS_SCOPE
    assert (cross_lock["device"], cross_lock["inode"]) == (lock.st_dev, lock.st_ino)
    assert datetime.fromisoformat(exiting[0]["at"]) <= datetime.fromisoformat(cross_lock["at"])
    for phase in ("compute", "check"):
        document = A.read(A.checked(evidence["native"][phase]["exit"]))
        assert document["native_exit"] == 0 and document["source"] == "OWN_SUBPROCESS_WAIT"
    return facts | {"ready": True, "technical_trace": A.pin(trace), "daily_result": A.pin(daily_result),
                    "cross_result": A.pin(result), "cross_flock": evidence["admission"]}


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
        from readback import main as readback
        readback(lease_fd=shared.fileno())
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
