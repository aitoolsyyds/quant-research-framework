"""Prepare the frozen October/November 2018 pair for a controller-ordered native run."""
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
import time

sys.path.append(str(Path(__file__).resolve().parent.parent / "wave15"))
import publication_baseline
import wave16_admission

HOME = Path(__file__).resolve().parent
WAVE8 = HOME.parent / "wave8"
sys.path.insert(0, str(HOME.parent / "wave5"))
import isolated_pair as frozen

frozen.context = cache(frozen.context)
A = frozen.audit
from processes import memory_available

SCOPE = "fiscal162.201810.201811"
PERIODS = ["201810", "201811"]
KEYS = 773388
EXCLUDED = {"fiscal162.201704.201705", "fiscal162.201706.201707", "fiscal162.201708.201709", "fiscal162.201710.201711"}
STAGING = HOME / "STAGING.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
CODE = Path(__file__).resolve()
V4 = A.GOAL / "fiscal_future56_post_candidate_v4"
PREVIOUS = "fiscal162.201808.201809"
LOCAL_READBACK = HOME.parent / "wave15/fiscal_wave15_readback.py"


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


def contains_proof(value, proof):
    if isinstance(value, dict):
        return value == proof or any(contains_proof(item, proof) for item in value.values())
    if isinstance(value, list):
        return any(contains_proof(item, proof) for item in value)
    return False


def live():
    return wave16_admission.live(sys.modules[__name__])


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
        # Hash only the two approved encoded oracle files. Decoding remains in the checker.
        assert body.is_relative_to(A.ROOT) and body.resolve() == body and body.stat().st_size == oracle["bytes"]
        assert A.pin(body) == oracle
        expected[period] = {"ready": ready, "expected_rows": oracle,
                            "frozen_key_sha256": record["expected_key_sha256"],
                            "frozen_sample_count": record["keys"]}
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
    reuse = wave16_admission.cache_witness(sys.modules[__name__], prepared)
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
                                oracle_numeric_reads_in_compute=0, staging_prepared_body_reads=0,
                                staging_oracle_checksum_reads=2, staging_oracle_numeric_decodes=0),
                baseline=proof,
                readback_module=A.pin(LOCAL_READBACK), shared_lock=lock_ref(),
                admission_module=A.pin(HOME/"wave16_admission.py"),
                publication_module=A.pin(Path(publication_baseline.__file__).resolve()),
                cross26_gate_code=A.pin(HOME/"cross_predecessor.py"),
                official_append_contracts=wave16_admission.OFFICIAL_APPENDS,
                cross26_attempt=A.pin(HOME/"CROSS26_ATTEMPT.json"),
                cross26_terminal=A.pin(HOME/"CROSS26_TERMINAL.json"),
                cache_reuse_witness=reuse, activation_requires_controller_order_receipt=True,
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


def lock_ref():
    st = A.HEAVY.stat()
    return {"path":str(A.HEAVY),"device":st.st_dev,"inode":st.st_ino}


def resources():
    observed = subprocess.run(["lsof","-Fp",str(A.HEAVY)],capture_output=True,text=True,check=False)
    return {"at":A.now(),"shared_lock":lock_ref(),"lock_acquisition_attempted":False,
            "open_descriptor_pids":[int(v[1:]) for v in observed.stdout.splitlines() if v.startswith("p")],
            "lsof_exit":observed.returncode,"available_memory_bytes":memory_available(),
            "available_disk_bytes":shutil.disk_usage(HOME).free}


def controller_order(path, staged, baseline):
    return wave16_admission.controller_order(sys.modules[__name__], path, staged, baseline)


def load_readback(reference):
    source = A.checked(reference)
    assert source == LOCAL_READBACK, "EXACT_FROZEN_READBACK_SOURCE_REQUIRED"
    spec = spec_from_file_location("_fiscal_wave16_reused_wave15_readback", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert Path(module.__file__).resolve() == LOCAL_READBACK
    return module.publish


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
    checker = frozen.check_fiscal
    assert Path(checker.__file__).resolve() == A.checked(saved["independent_adapter"])
    kernel = checker.comparator(policy)
    results = {}
    for p in PERIODS:
        expected = saved["expected"][p]
        A.checked(expected["expected_rows"])
        manifest = ready["commits"][p]
        assert not manifest["pending"] and not manifest["uncommitted"] and len(manifest["commits"]) == 64
        results[p] = checker.compare_month(kernel, p, OUT / f"period={p}", controls["calculation_plan"]["months"][p],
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


def stable_baseline(sha):
    prior=wave16_admission.previous()
    def ledger_stamp():
        facts=[(prior.CONTROL/name).stat() for name in prior.L.NAMES]
        return tuple((st.st_ino,st.st_size,st.st_mtime_ns) for st in facts)

    for attempt in range(5):
        old_stamp=ledger_stamp()
        try:
            staged, meta=admitted(sha)
            return staged, meta, publication_baseline.capture(meta,prior.JOURNAL)
        except publication_baseline.UnprovedBaseline as issue:
            if attempt==4 or str(issue) not in {"OFFICIAL_JOURNAL_ACTIVE","LEDGER_HASH_OR_PATH_CHANGED"}:
                raise
            time.sleep(.2)
        except (AssertionError, ValueError):
            if attempt==4 or (old_stamp==ledger_stamp() and not (prior.JOURNAL/"active.json").exists()):
                raise
            time.sleep(.2)


def archive_progress(name, raw):
    path=RUN/name
    with path.open("xb") as file:
        file.write(raw[publication_baseline.PROGRESS])
        file.flush()
        os.fsync(file.fileno())
    return A.pin(path)


def run(sha, release=None):
    if release is None:
        print("CONTROLLER_LOCK_ORDER_RECEIPT_REQUIRED_NO_LOCK_ATTEMPT")
        return 75
    saved, live_before_lock = admitted(sha)
    A.checked(saved["admission_module"])
    assert A.checked(saved["publication_module"]) == Path(publication_baseline.__file__).resolve()
    source = controller_order(release, saved, live_before_lock)
    if source is None:
        return 75
    publish = load_readback(saved["readback_module"])
    if resources()["open_descriptor_pids"]:
        print("SHARED_LOCK_STILL_IN_USE_NO_LOCK_ATTEMPT")
        return 75
    with A.HEAVY.open("rb") as shared:
        try:
            fcntl.flock(shared.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        lock, real = os.fstat(shared.fileno()), A.HEAVY.stat()
        assert (lock.st_dev, lock.st_ino) == (real.st_dev, real.st_ino)
        started=A.now()
        saved, baseline, before = stable_baseline(sha)
        assert source == controller_order(release, saved, baseline)
        assert not RUN.exists()
        assert memory_available() >= saved["caps"]["rss_bytes"]
        assert shutil.disk_usage(HOME).free >= saved["caps"]["disk_reserve_bytes"] + saved["caps"]["output_bytes"]
        RUN.mkdir()
        admitted_progress=archive_progress("admitted_progress.json",before)
        A.save(RUN / "admission.json", dict(at=started, code=A.pin(CODE), staged=A.pin(STAGING), readback=baseline,
               progress_raw=admitted_progress,
               lock_device=lock.st_dev, lock_inode=lock.st_ino, predecessors=source))
        launch = previous_launcher()
        for phase in ("compute", "check"):
            if launch(phase, shared, sha):
                return 1
        _, closing, after=stable_baseline(sha)
        A.save(RUN / "final_live_readback.json", closing)
        transition=publication_baseline.prove(baseline,closing,before,after,
            releases=saved["official_append_contracts"],started=started,ended=A.now())
        closed_progress=archive_progress("closing_progress.json",after)
        transition.update(admitted_progress=admitted_progress,closing_progress=closed_progress)
        path=RUN/"publication_baseline.json"
        A.save(path,transition)
        publish(sys.modules[__name__], lease_fd=shared.fileno(), transition=A.pin(path))
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["stage"]:
            A.save(STAGING, stage())
            print(json.dumps(A.pin(STAGING), ensure_ascii=False))
        case ["verify-stage", sha]:
            saved, baseline = admitted(sha)
            print(json.dumps({"scope": SCOPE, "keys": saved["expected_keys"], "B": saved["expected_samples"],
                              "official_months": baseline["official_months"], "lock_attempted": False}, ensure_ascii=False))
        case ["controller-preflight", sha, receipt]:
            saved, baseline = admitted(sha)
            decision = controller_order(Path(receipt).resolve(), saved, baseline)
            openers = resources()["open_descriptor_pids"]
            print(json.dumps({"scope": SCOPE, "order_valid": bool(decision), "lock_openers": openers,
                              "lock_attempted": False, "production_started": False}, ensure_ascii=False))
            sys.exit(0 if decision and not openers else 75)
        case ["resources"]:
            print(json.dumps(resources(), ensure_ascii=False, indent=2))
        case ["run", sha]:
            sys.exit(run(sha))
        case ["run", sha, receipt]:
            sys.exit(run(sha, Path(receipt).resolve()))
        case ["child", phase, fd, sha]:
            child(phase, int(fd), sha)
        case _:
            sys.exit("run_pair.py stage | verify-stage SHA | controller-preflight SHA RECEIPT | resources | run SHA RECEIPT")
