"""Prepare the frozen February/March 2018 pair and launch only with the controller’s actual sequence receipt."""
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

SCOPE = "fiscal162.201802.201803"
PERIODS = ["201802", "201803"]
KEYS = 754596
EXCLUDED = {"fiscal162.201704.201705", "fiscal162.201706.201707", "fiscal162.201708.201709", "fiscal162.201710.201711"}
STAGING = HOME / "STAGING.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
CODE = Path(__file__).resolve()
V4 = A.GOAL / "fiscal_future56_post_candidate_v4"
PREVIOUS = "fiscal162.201712.201801"
LOCAL_READBACK = HOME / "fiscal_wave12_readback.py"
EARLY_B_SOURCE = HOME / "early_b.py"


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
    post = collector()
    context, _ = post.T.lc.load()
    base = context["base"]
    import fiscal_recovery_201710 as adopted
    official = adopted.read_ledger(post.T, A.CTL, base)
    assert set(adopted.accepted_records(post.T, base, official)) == EXCLUDED
    previous_ref = A.pin(HOME.parent / "wave11/DAILY6_FISCAL_TERMINAL.json")
    previous_evidence = A.read(A.checked(previous_ref))
    assert previous_evidence["scope"] == PREVIOUS and previous_evidence["exit_code"] == 0
    assert previous_evidence["structure_keys"] == 753462 and previous_evidence["shared_lock_released"]
    assert previous_evidence["prespecified_samples"] == 5832 and previous_evidence["prespecified_differences"] == 0
    proof_ref = previous_evidence["verification"]
    A.checked(proof_ref)
    indexed = official["index"]["pairs"].get(PREVIOUS)
    if indexed:
        matches = [row for line in official["raw"][post.L.EVENTS].splitlines()
                   if (row := json.loads(line)).get("task_id") == PREVIOUS and row.get("event") == post.L.EVENT]
        assert len(matches) == 1 and matches[0]["standalone_recovery"] == indexed["recovery"]
        assert indexed["structure_keys"] == 753462 and indexed["prespecified_numeric_cases"] == 5832
        assert contains_proof(indexed["recovery"], proof_ref), "PRIOR_FORMAL_RECOVERY_MUST_BIND_REAL_VERIFICATION"
    else:
        assert not set(PREVIOUS.split(".")[1:]).intersection(official["official"])
    policy_pin, policy, _, _ = frozen_controls()
    upcoming = sorted(k for k in base["nodes"] if k.startswith("fiscal162.")
        and k != PREVIOUS and k.split(".")[1:] in policy["fiscal_pairs"]
        and not set(k.split(".")[1:]).intersection(official["official"]))
    assert upcoming and upcoming[0] == SCOPE
    state = A.scheduler_capture()
    row = state["tasks"][SCOPE]
    node = base["nodes"][SCOPE]
    assert node["identity"] == row["identity"] and row["state"] == "pending"
    assert row["compute_attempts"] == row["check_attempts"] == 0
    assert row["receipt"] is row["result_identity"] is None
    assert list(node["task"]["command"][6:8]) == [policy_pin["path"], policy_pin["sha256"]]
    original_output = Path(node["task"]["outputs"][0])
    original_attempt = A.LIVE / "attempts" / SCOPE
    assert not original_output.exists() and not original_attempt.exists()
    old = A.read(HOME.parent / "wave5/LIVE_READBACK.json")
    pids = {54806,67237,67240}
    members = {str(k): v for k,v in A.ps_members(pids).items()}
    assert members == old["observed_process_members"]
    owner = old["original_owner"]
    assert A.process_identity(owner["pid"]) == (owner["pgid"],owner["start_identity"])
    for k in (A.APR,A.JUN):
        entry = old["active_scope_cache"][k]
        worker = entry["worker"]
        assert A.process_identity(worker["pid"]) == (worker["pgid"],worker["start_identity"])
        assert state["tasks"][k] == entry["row"]
    assert {k for k,v in state["tasks"].items() if v["state"] in {"running","checking"}} == {A.APR,A.JUN}
    active = []
    processes = subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="],text=True,timeout=5)
    for line in processes.splitlines():
        pid,status,command = line.strip().split(maxsplit=2)
        if "Python" in command.split(maxsplit=1)[0] and SCOPE in command and not status.startswith("Z"):
            active.append(int(pid))
    assert not active
    total = len(official["official"]),sum(official["official"].values())
    return {"official_months":total[0],"official_keys":total[1],"fiscal_index":A.pin(A.CTL/post.L.INDEX),
            "prior_pair_formal":bool(indexed),"prior_pair_native_success":previous_ref,
            "prior_pair_formal_identity":None if not indexed else indexed["recovery"]["independent_recovery_identity"],
            "previously_accepted":{k:official["index"]["pairs"][k]["recovery"]["independent_recovery_identity"]
                                   for k in sorted(EXCLUDED)},
            "task_identity":row["identity"],"original_state":row["state"],"original_attempts":0,
            "original_output":str(original_output),"original_attempt":str(original_attempt),
            "target_active_native_pids":active,"old_processes":members,"earliest_frozen_candidates":upcoming[:5]}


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
                readback_module=A.pin(LOCAL_READBACK), early_b_code=A.pin(EARLY_B_SOURCE), shared_lock=lock_ref(),
                activation_requires_controller_order_receipt=True,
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
    if not path.is_file() or not baseline["prior_pair_formal"]:
        print("WAIT_FOR_PRIOR_FORMAL_POST_AND_CONTROLLER_LOCK_ORDER_NO_LOCK_ATTEMPT")
        return None
    reference = A.pin(path)
    receipt = A.read(A.checked(reference))
    assert receipt["scope"] == SCOPE and receipt["staging"] == A.pin(STAGING)
    assert receipt["shared_lock"] == staged["shared_lock"] == lock_ref()
    assert receipt["status"] == "RELEASED_FOR_THIS_SCOPE"
    for predecessor in receipt["predecessors"]:
        A.checked(predecessor["verified_terminal_and_release"])
        if A.process_identity(predecessor["pid"]) == tuple(predecessor["identity"]):
            print("PRIOR_ORDERED_OWNER_STILL_ACTIVE_NO_LOCK_ATTEMPT")
            return None
    return {"ready":True,"controller_order_receipt":reference}


def load_readback(reference):
    source = A.checked(reference)
    assert source == LOCAL_READBACK, "WAVE12_EXACT_READBACK_SOURCE_REQUIRED"
    spec = spec_from_file_location("_fiscal_wave12_pinned_readback", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert Path(module.__file__).resolve() == LOCAL_READBACK
    return module.publish


@cache
def load_early_b(path, sha):
    assert Path(path) == EARLY_B_SOURCE and A.pin(EARLY_B_SOURCE)["sha256"] == sha
    spec = spec_from_file_location("_fiscal_pinned_early_b", EARLY_B_SOURCE)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def early_b(stage):
    ref = stage["early_b_code"]
    return load_early_b(ref["path"], ref["sha256"])


def compare_frozen_month(period, saved, commits):
    import pyarrow as pa

    checker = frozen.check_fiscal
    assert Path(checker.__file__).resolve() == A.checked(saved["independent_adapter"])
    policy_ref, policy, _, controls = frozen_controls()
    assert policy_ref == saved["policy"]
    expected = saved["expected"][period]
    assert controls["independent_ready"][period] == expected["ready"]
    plan = controls["calculation_plan"]["months"][period]
    assert plan["decision_at"] == saved["calendar"][period]["decision_at"]
    A.checked(expected["expected_rows"])
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    return checker.compare_month(checker.comparator(policy), period, OUT / f"period={period}",
                                 plan, expected["ready"], commits)


def check(saved):
    terminal, attempt, ready = [A.read(path) for path in
        (RUN / "compute.exit.json", OUT / "attempt.json", OUT / "RESULT_READY.json")]
    assert terminal["exit_code"] == 0 and terminal["pid"] == attempt["pid"]
    assert ready["native_scope"] == SCOPE and attempt["plan"] == attempt["release"] == ready["policy"] == saved["policy"]
    body = A.read(A.checked(ready["result"]))
    assert body["keys"] == KEYS and body["original_inputs"] == body["independent_answer_reads"] == 0
    probe = early_b(saved)
    results, selections = {}, {}
    for p in PERIODS:
        manifest = ready["commits"][p]
        assert not manifest["pending"] and not manifest["uncommitted"] and len(manifest["commits"]) == 64
        commits = {int(k): v for k, v in manifest["commits"].items()}
        results[p], selections[p] = probe.select(sys.modules[__name__], p, ready,
                                                  lambda: compare_frozen_month(p, saved, commits))
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert rss <= 2 * 2**30
    A.save(RUN / "independent_comparison.json", dict(at=A.now(), scope=SCOPE, pid=os.getpid(),
           results=results, policy=saved["policy"], code=saved["comparator"], result=ready["result"],
           ready=A.pin(OUT / "RESULT_READY.json"), expected=saved["expected"], peak_rss_bytes=rss,
           early_b_selection=selections, official_posted=False, all_keys_independent_arithmetic=False))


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


def launch(phase, shared, sha, stage):
    env = {k: os.environ[k] for k in ("HOME", "USER", "LANG", "LC_ALL", "TZ") if k in os.environ}
    env.update(PATH="/usr/bin:/bin:/usr/sbin:/sbin", TMPDIR=str(RUN), PYTHONDONTWRITEBYTECODE="1")
    for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
                 "POLARS_MAX_THREADS", "MKL_NUM_THREADS", "ARROW_NUM_THREADS"):
        env[name] = "2"
    fd = shared.fileno()
    cmd = [str(A.PYTHON), "-B", "-u", str(CODE), "child", phase, str(fd), sha]
    started = A.now()
    with (RUN / f"{phase}.log").open("x") as log:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                env=env, pass_fds=(fd,), start_new_session=True)
        identity = A.process_identity(proc.pid)
        lock_stat = os.fstat(fd)
        A.save(RUN / f"{phase}.launch.json", dict(at=started, pid=proc.pid, argv=cmd,
               argv_sha256=A.digest(cmd), observed_process_identity=identity,
               heavy_lock_device=lock_stat.st_dev, heavy_lock_inode=lock_stat.st_ino))
        print(f"{phase} PID {proc.pid} started on V1.2 heavy lock {lock_stat.st_ino}", flush=True)
        optional = None
        if phase == "compute":
            early = early_b(stage)
            status, optional = early.wait_with_first_month(sys.modules[__name__], proc, sha, fd, env)
        else:
            status = proc.wait()
    actual_result_ready = A.pin(OUT / "RESULT_READY.json") if phase == "compute" and status == 0 else None
    A.save(RUN / f"{phase}.exit.json", dict(at=A.now(), pid=proc.pid, exit_code=status, argv=cmd,
           argv_sha256=A.digest(cmd), launched=A.pin(RUN / f"{phase}.launch.json"),
           source="OWN_SUBPROCESS_WAIT", sqlite_written=False, result_ready=actual_result_ready))
    if optional is not None:
        try:
            optional.finish(sys.modules[__name__])
        except early.REJECT as exc:
            print(f"EARLY_B_FALLBACK {type(exc).__name__}: {exc}", flush=True)
    print(f"{phase} PID {proc.pid} exited {status}", flush=True)
    return status


def run(sha, release=None):
    if release is None:
        print("CONTROLLER_LOCK_ORDER_RECEIPT_REQUIRED_NO_LOCK_ATTEMPT")
        return 75
    saved, live_before_lock = admitted(sha)
    source = controller_order(release, saved, live_before_lock)
    if source is None:
        return 75
    publish = load_readback(saved["readback_module"])
    with A.HEAVY.open("rb") as shared:
        try:
            fcntl.flock(shared.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        lock, real = os.fstat(shared.fileno()), A.HEAVY.stat()
        assert (lock.st_dev, lock.st_ino) == (real.st_dev, real.st_ino)
        saved, baseline = admitted(sha)
        assert source == controller_order(release, saved, baseline)
        assert not RUN.exists()
        assert memory_available() >= saved["caps"]["rss_bytes"]
        assert shutil.disk_usage(HOME).free >= saved["caps"]["disk_reserve_bytes"] + saved["caps"]["output_bytes"]
        RUN.mkdir()
        A.save(RUN / "admission.json", dict(at=A.now(), code=A.pin(CODE), staged=A.pin(STAGING), readback=baseline,
               lock_device=lock.st_dev, lock_inode=lock.st_ino, predecessors=source))
        for phase in ("compute", "check"):
            if launch(phase, shared, sha, saved):
                return 1
        A.save(RUN / "final_live_readback.json", admitted(sha)[1])
        publish(sys.modules[__name__], lease_fd=shared.fileno())
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["stage"]:
            A.save(STAGING, stage())
            print(json.dumps(A.pin(STAGING), ensure_ascii=False))
        case ["resources"]:
            print(json.dumps(resources(), ensure_ascii=False, indent=2))
        case ["run", sha]:
            sys.exit(run(sha))
        case ["run", sha, receipt]:
            sys.exit(run(sha, Path(receipt).resolve()))
        case ["child", phase, fd, sha]:
            child(phase, int(fd), sha)
        case _:
            sys.exit("run_pair.py stage | resources | run <STAGING_SHA> <CONTROLLER_ORDER_RECEIPT>")
