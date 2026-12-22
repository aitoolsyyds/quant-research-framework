"""Review Wave18 through the original three-file journal. Post is controller-only."""
from copy import deepcopy
from datetime import datetime
from functools import cache
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType, SimpleNamespace

HOME = Path(__file__).resolve().parent
PROD = HOME.parent / "production_candidate"
sys.path.insert(0, str(PROD))
import wave18_run as w

prior = w.source.previous
A, T, L = w.A, prior.T, prior.L
CTL, JOURNAL = prior.CONTROL, prior.JOURNAL
TASK, PERIODS = w.SCOPE, tuple(w.PERIODS)
BASELINE = (110, 42_303_384)
EXPECTED = (112, 43_072_236)
KEYS = {"201902": 384_750, "201903": 384_102}
SAMPLES = 5_832
STAGE_SHA = "78ed5761f067f28ca0425c980f8b51645752b3e90193fcd34f399e00d9d022e6"
ORDER_SHA = "ee32028840ff8c5d724992e5fca4b78a1d96dacd5fcc355eb0e29970aae045f2"
OWNER = w.predecessor.ISSUER
LAUNCH = w.BOARD / "LAUNCH.json"
WAIT = w.BOARD / "WAIT.json"
RELEASE = w.BOARD / "SAME_INODE_RELEASE.json"
PROOF = PROD / "VERIFICATION.json"
ADMISSION = w.RUN / "admission.json"
TERMINAL = HOME / "NATIVE_TERMINAL_READBACK.json"
BINDING = HOME / "ADOPTION_BINDING.json"
REVIEW = HOME / "INDEPENDENT_REVIEW.json"
RESULT = HOME / "RESULT.json"
FIXTURE = HOME / "fixtures"
PRIOR = {task: (w.WAVE.parent / path) for task, path in prior.PRIOR.items()} | {
    prior.TASK: prior.HOME / "FORMAL_ACCEPTANCE.json",
}
ROUTE = "ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201902_201903"


def require(condition, code):
    if not condition:
        raise ValueError(code)


def pin(path):
    return A.pin(path)


def save(path, value):
    value = json.loads(json.dumps(value, ensure_ascii=False))
    if path.is_file():
        require(A.read(path) == value, "EXISTING_EVIDENCE_DIFFERS:" + path.name)
        return pin(path)
    require(path.resolve().is_relative_to(HOME), "PRIVATE_EVIDENCE_PATH_REQUIRED")
    L.durable(path, L.wire(value))
    require(A.read(path) == value, "PRIVATE_EVIDENCE_READBACK_FAILED")
    return pin(path)


def stat_ref(path):
    stat = path.stat()
    return {"path": str(path), "device": stat.st_dev, "inode": stat.st_ino}


def audit(event, args):
    """The shared heavy lock may only be stat'ed; review cannot open shared files for writing."""
    if event == "open":
        path, _, flags = args
        if isinstance(path, (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(path)).resolve()
            require(path != A.HEAVY, "PRODUCTION_HEAVY_LOCK_OPEN_FORBIDDEN")
            if flags & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
                require(path.is_relative_to(HOME), "PRIVATE_WRITE_PATH_REQUIRED")
    if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename"}:
        paths = args[:2] if event == "os.rename" else args[:1]
        require(all(Path(os.fsdecode(path)).resolve().is_relative_to(HOME) for path in paths),
                "PRIVATE_MUTATION_PATH_REQUIRED")


@cache
def input_evidence():
    stage, stage_ref = w.staged(STAGE_SHA)
    order, order_ref = w.read_order(ORDER_SHA)
    admission = A.read(ADMISSION)
    launch = A.read(LAUNCH)
    compute = A.read(w.RUN / "compute.launch.json")
    compute_id = A.read(w.RUN / "compute.identity.json")
    w.check_order(order, stage, stage_ref, admitted_at=admission["at"])
    require(stage["scope"] == TASK and tuple(stage["periods"]) == PERIODS
            and stage["expected_samples"] == SAMPLES and stage["expected_keys"] == sum(KEYS.values())
            and {p: month["keys"] for p, month in stage["calendar"].items()} == KEYS
            and {p: month["frozen_sample_count"] for p, month in stage["expected"].items()}
            == dict.fromkeys(PERIODS, 2916), "FROZEN_WAVE18_SCOPE_MISMATCH")
    require(launch["scope"] == TASK and launch["source"] == "ACTUAL_CHILD_LAUNCH"
            and launch["argv"] == [str(A.PYTHON), "-B", "-u", str(w.CODE), "run", STAGE_SHA, ORDER_SHA]
            and launch["pid"] == admission["pid"] == compute_id["ppid"] == 29928
            and launch["identity"] == admission["parent_identity"]
            and launch["staged"] == admission["staged"] == stage_ref
            and launch["order"] == admission["predecessors"]["controller_order_receipt"] == order_ref
            and admission["predecessors"]["queue_predecessors"] == stage["predecessors"]
            and admission["code"] == pin(w.CODE) and admission["readback"] == stage["baseline"],
            "ORIGINAL_PARENT_ADMISSION_MISMATCH")
    require(compute["pid"] == compute_id["pid"] == compute_id["pgid"] == 30246
            and compute["observed_process_identity"] == [30246, compute_id["start_identity"]]
            and compute["argv"] == [str(A.PYTHON), "-B", "-u", str(w.CODE), "child", "compute", "3", STAGE_SHA]
            and A.digest(compute["argv"]) == compute["argv_sha256"]
            and compute_id["staged_sha256"] == STAGE_SHA, "ORIGINAL_COMPUTE_LAUNCH_MISMATCH")
    lock = stat_ref(A.HEAVY)
    require(lock == stage["shared_lock"] == order["shared_lock"]
            and lock["device"] == admission["lock_device"] == compute["heavy_lock_device"]
            == compute_id["inherited_lock_device"]
            and lock["inode"] == admission["lock_inode"] == compute["heavy_lock_inode"]
            == compute_id["inherited_lock_inode"], "ORIGINAL_LOCK_INODE_MISMATCH")
    require((stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BASELINE
            and stage["baseline"]["original_state"] == "pending" and stage["baseline"]["original_attempts"] == 0,
            "ORIGINAL_QUEUE_OR_BASELINE_MISMATCH")
    pin_set = {"staging": stage_ref, "order": order_ref, "native_entry": pin(w.CODE),
               "launch": pin(LAUNCH), "compute_launch": pin(w.RUN / "compute.launch.json"),
               "compute_identity": pin(w.RUN / "compute.identity.json"), "admission": pin(ADMISSION),
               "admitted_progress": admission["progress_raw"], "policy": stage["policy"],
               "prior_formal": stage["predecessors"]["wave17_formal"],
               "prior_terminal": stage["predecessors"]["wave17_native"],
               "prior_release": stage["predecessors"]["wave17_release"],
               "cross_terminal": stage["predecessors"]["cross_result"],
               "cross_release": stage["predecessors"]["cross_exclusive_release"],
               "wave17_code": pin(Path(prior.__file__)), "journal_code": pin(Path(L.__file__)),
               "candidate_driver": pin(Path(__file__))}
    for ref in pin_set.values():
        A.checked(ref)
    return stage, admission, launch, compute_id, pin_set


def raw_book(ctl):
    return {name: L.read(ctl / name) for name in L.NAMES}


def book_hashes(raw):
    return {name: L.sha(data) for name, data in raw.items()}


def check_baseline(state):
    stage = input_evidence()[0]
    require(prior.shared.totals(state) == BASELINE and all(p not in state["official"] for p in PERIODS),
            "FISCAL_110_MONTH_BASELINE_MOVED")
    expected = stage["baseline"]["fiscal_transaction_files"]
    for name in L.NAMES:
        require(L.sha(state["raw"][name]) == expected[name]["sha256"], "FROZEN_BOOK_MOVED:" + name)


def read_baseline(base):
    """Snapshot without taking the write journal or production heavy lock."""
    require(not (JOURNAL / "active.json").exists(), "FORMAL_JOURNAL_ACTIVE_RETRY")
    state = T.N["read_ledger"](CTL, base)
    check_baseline(state)
    require(raw_book(CTL) == state["raw"] and not (JOURNAL / "active.json").exists(),
            "FORMAL_SNAPSHOT_CHANGED_RETRY")
    return state


def check_measurements(months, month_checks, commits, keys, count, differences):
    require(tuple(months) == tuple(month_checks) == PERIODS, "WRONG_WAVE18_MONTHS")
    require({p: months[p]["keys"] for p in PERIODS} == KEYS and keys == sum(KEYS.values())
            and tuple(commits) == PERIODS and all(len(commits[p]) == 64 for p in PERIODS), "WRONG_WAVE18_STRUCTURE")
    require(count == SAMPLES and differences == 0
            and all(month_checks[p]["independent_cases"] == months[p]["prespecified_numeric_cases"] == 2916
                    and month_checks[p]["difference_count"] == 0 for p in PERIODS), "INCOMPLETE_WAVE18_SAMPLES")


def missing():
    required = (w.RUN / "compute.exit.json", w.RUN / "check.launch.json", w.RUN / "check.identity.json",
                w.RUN / "check.exit.json", w.RUN / "independent_comparison.json",
                w.RUN / "final_live_readback.json", w.RUN / "publication_baseline.json",
                PROOF, WAIT, RELEASE)
    return [str(path) for path in required if not path.is_file()]


def time_value(value):
    return datetime.fromisoformat(value)


@cache
def terminal():
    require(not missing(), "WAIT_FOR_ACTUAL_WAVE18_TERMINALS:" + ", ".join(missing()))
    stage, admission, launch, compute_id, refs = input_evidence()
    wait, release = A.read(WAIT), A.read(RELEASE)
    proof_ref = pin(PROOF)
    proof = w.source.bound(proof_ref)
    require(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == TASK
            and wait["pid"] == launch["pid"] and type(wait["native_exit"]) is int and wait["native_exit"] == 0
            and wait["launch"] == refs["launch"]
            and A.checked(wait["stdout"]) == w.BOARD / "native.stdout"
            and A.checked(wait["stderr"]) == w.BOARD / "native.stderr", "ORIGINAL_PARENT_WAIT_REQUIRED")
    lock = stage["shared_lock"]
    require({k: release[k] for k in lock} == lock == stat_ref(A.HEAVY)
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and release["native_parent_wait"] == pin(WAIT) and release["production_verification"] == proof_ref
            and release["acquired"] is release["closed"] is True
            and time_value(wait["at"]) <= time_value(release["acquired_at"]) <= time_value(release["closed_at"]),
            "ORIGINAL_EXCLUSIVE_INODE_RELEASE_REQUIRED")
    require(w.resources()["shared_lock"] == lock, "ORIGINAL_LOCK_STAT_CHANGED")
    require(proof["scope"] == TASK and proof["task_identity"] == stage["baseline"]["task_identity"]
            and proof["staged"] == refs["staging"] and proof["expected"] == stage["expected"]
            and proof["verification_published_under_shared_flock"] is True and proof["shared_lock"] == lock
            and proof["official_unchanged"] == stage["baseline"], "ORIGINAL_VERIFICATION_BINDING_MISMATCH")
    transition_ref = proof["publication_baseline"]
    require(A.checked(transition_ref) == w.RUN / "publication_baseline.json", "ORIGINAL_PUBLICATION_PATH")
    transition = w.source.bound(transition_ref)
    require(transition["admitted_progress"] == admission["progress_raw"]
            and transition["admission"] == transition["closing"] == stage["baseline"]["fiscal_transaction_files"]
            and A.checked(transition["closing_progress"]) == w.RUN / "closing_progress.json",
            "ORIGINAL_THREE_BOOK_TRANSITION_MISMATCH")
    current = w.terminal_readback()
    require(current["status"] == "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK"
            and current["production_verification"] == proof_ref and current["parent_actual_wait"] == pin(WAIT),
            "ORIGINAL_TERMINAL_READBACK_MISMATCH")
    check_measurements(proof["structure"], proof["independent_month_reports"], proof["commit_pins"], proof["keys"],
                       proof["prespecified_samples"], proof["prespecified_differences"])
    require(len(proof["payload_pins"]) == 896, "ORIGINAL_128_BUCKET_CLOSURE")
    native = current["native"]
    require(native == proof["native"] and native["compute"]["pid"] == compute_id["pid"]
            and all(type(row["exit_code"]) is int and row["exit_code"] == 0 for row in native.values()),
            "ORIGINAL_A_B_EXIT_0_REQUIRED")
    return current | {"release": pin(RELEASE), "publication_baseline": transition_ref, "original_launch": refs["launch"]}


@cache
def previous_adapter():
    return prior.adapter_for(*prior.native.check())


def adapter_for(proof_ref):
    # Reuse the accepted October template through Wave17, retaining its native record/closure checks.
    template = prior.prior.prior.prior.prior.prior_pair.previous.previous
    env = template.__dict__.copy()
    env.update(previous=previous_adapter(), home=lambda _: PROD, TASK=TASK, PERIODS=PERIODS,
               KEYS=sum(KEYS.values()), PRIOR=PRIOR, PROOF_SHA=proof_ref["sha256"], ROUTE=ROUTE)

    def pinned_read(target, ref, path):
        return template.pinned_read(target, ref, BINDING if path == PROD / BINDING.name else path)

    def native_phase(target, base, binding, phase, row, proof):
        current = w.ENGINE.read_proof(w, phase, A.read(ADMISSION), proof["staged"])
        require(current == row and current == terminal()["native"][phase], "NATIVE_PHASE_CHANGED_AFTER_READBACK")
        return (w.source.bound(row[key]) for key in ("launch", "wait"))

    env.update(pinned_read=pinned_read, native_phase=native_phase)
    body = cache(FunctionType(template.verified_body.__wrapped__.__code__, env))

    def verified_body(target, core_key, wire):
        out = body(target, core_key, wire)
        bound = out[1]
        require(A.checked(bound["terminal"]) == TERMINAL and w.source.bound(bound["terminal"]) == terminal()
                and bound["verification"] == proof_ref
                and bound["original_inputs"] == input_evidence()[4], "WAVE18_BINDING_TERMINAL_MISMATCH")
        return out

    env["verified_body"] = verified_body
    names = ("candidate", "accepted_records", "read_ledger", "verify_prior", "changes_for")
    for name in names:
        env[name] = FunctionType(getattr(template, name).__code__, env)
    return SimpleNamespace(**{name: env[name] for name in names})


@cache
def load_context():
    # The original loader also reads the live ledger. Load its unchanged inputs independently
    # so the original journal can recover a partially replaced ledger.
    modules = T.lc.load.__globals__
    archive = modules["archive"]
    context = archive.v1.load(archive.BINDING, archive.BINDING_SHA)
    current = modules["evidence_v2"].load()
    base = context["base"]
    return context | {"base": base | {"nodes": base["nodes"] | current["nodes"],
                    "limits": current["limits"], "versions": current["versions"]}}


def fixture_candidate(base):
    months = {p: {"keys": keys, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
              for p, keys in KEYS.items()}
    return {"task_id": TASK, "identity": base["nodes"][TASK]["identity"], "months": months,
            "structure_keys": sum(KEYS.values()), "prespecified_numeric_cases": SAMPLES,
            "sqlite_result_identity": None, "result_origin": "PRIVATE_TRANSACTION_FIXTURE_ONLY",
            "effects": False}


def fixture_txn(candidate):
    def changes(ctl, state, records):
        require(ctl.is_relative_to(FIXTURE), "FIXTURE_CANNOT_TARGET_OFFICIAL_BOOKS")
        require(records == [candidate], "PRIVATE_EXACT_FIXTURE_ONLY")
        existing = state["index"]["pairs"].get(TASK)
        require(existing is None or existing == candidate, "PRIVATE_CONFLICTING_REPEAT")
        if existing is None:
            check_baseline(state)
        return T.v1.changes(ctl, deepcopy(state), records)

    return FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})


def real_candidate(base):
    proof = terminal()["production_verification"]
    adapter = adapter_for(proof)
    return adapter, *prior.shared.prepare_candidate(adapter, base, pin(BINDING))


def guard_private(ctl, journal):
    require(ctl.resolve() == ctl and journal.resolve() == journal and ctl.parent == journal.parent
            and ctl.name == "control" and journal.name == "journal"
            and ctl.parent.is_relative_to(FIXTURE), "PRIVATE_COPY_REQUIRED")


def reject(callback, expected):
    try:
        callback()
    except (AssertionError, ValueError) as failure:
        require(expected in str(failure), "WRONG_REJECTION:" + str(failure))
        return str(failure)
    raise ValueError("MISSING_REJECTION:" + expected)


def interrupt(role, ctl, journal, boundary):
    guard_private(ctl, journal)
    require(boundary in (L.EVENTS, L.PROGRESS) and os.getpgid(0) == os.getpid(), "PRIVATE_CHILD_REQUIRED")
    base = load_context()["base"]
    if role == "fixture":
        record = fixture_candidate(base)
        txn = fixture_txn(record)
    else:
        _, record, txn = real_candidate(base)
    with L.writer(journal):
        state = T.N["read_ledger"](ctl, base)
        check_baseline(state)

        def stop(name):
            if name == boundary:
                save(ctl.parent / "PRIVATE_INTERRUPTION.json",
                     {"pid": os.getpid(), "file": name, "journal": str(journal), "role": role})
                os.kill(os.getpid(), signal.SIGKILL)

        txn(ctl, journal, state, [record], before_replace=stop)
    raise ValueError("EXPECTED_PRIVATE_INTERRUPTION")


def copy_to(root, raw):
    ctl, journal = root / "control", root / "journal"
    guard_private(ctl, journal)
    ctl.mkdir(parents=True)
    for name, data in raw.items():
        L.durable(ctl / name, data)
    return ctl, journal


def rehearse(role, state, record, txn, base):
    FIXTURE.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix=role + "-", dir=FIXTURE))
    raw = state["raw"]
    trials = []
    for case, boundary in (("event", L.EVENTS), ("progress", L.PROGRESS), ("foreign_hash", L.PROGRESS)):
        location = root / case
        ctl, journal = copy_to(location, raw)
        cmd = [str(A.PYTHON), "-B", str(Path(__file__)), "interrupt", role, str(ctl), str(journal), boundary]
        child = subprocess.Popen(cmd, cwd=A.ROOT, start_new_session=True,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with child:
            try:
                stdout, stderr = child.communicate(timeout=180)
            except subprocess.TimeoutExpired:
                child.kill()
                child.communicate()
                raise
        require(child.returncode == -signal.SIGKILL, "PRIVATE_INTERRUPT_FAILED:" + stderr)
        marker = location / "PRIVATE_INTERRUPTION.json"
        require(A.read(marker) == {"pid": child.pid, "file": boundary, "journal": str(journal), "role": role},
                "PRIVATE_INTERRUPT_MARKER_MISMATCH")
        receipt = save(location / "PRIVATE_CHILD_WAIT.json",
                       {"argv": cmd, "pid": child.pid, "returncode": child.returncode,
                        "stdout": stdout, "stderr": stderr, "interruption": pin(marker)})
        active = A.read(journal / "active.json")
        partial = book_hashes(raw_book(ctl))
        require(active["tasks"] == [TASK] and active["before"] == book_hashes(raw)
                and partial == active["before"] | {name: active["after"][name]
                    for name in L.NAMES[:L.NAMES.index(boundary)]}, "PRIVATE_CRASH_PHASE_MISMATCH")
        row = {"case": case, "boundary": boundary, "private_child_wait": receipt, "partial_sha256": partial}
        with L.writer(journal):
            if case == "foreign_hash":
                changed = ctl / "private-progress-foreign"
                L.durable(changed, L.read(ctl / L.PROGRESS) + b" ")
                os.replace(changed, ctl / L.PROGRESS)
                altered = raw_book(ctl)
                row["rejected"] = reject(lambda: L.recover(ctl, journal), "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                require(raw_book(ctl) == altered and A.read(journal / "active.json") == active,
                        "PRIVATE_RECOVERY_WROTE_AFTER_CONFLICT")
            else:
                row["recovered"] = L.recover(ctl, journal)
                after = T.N["read_ledger"](ctl, base)
                prior.shared.original.compare(state, after["raw"], [TASK], [record])
                require(row["recovered"] == [TASK] and prior.shared.totals(after) == EXPECTED,
                        "PRIVATE_RECOVERY_TOTALS")
                require(txn(ctl, journal, after, [record], before_replace=lambda _: None) == [] and raw_book(ctl) == after["raw"]
                        and not (journal / "active.json").exists(), "PRIVATE_REPEAT_CHANGED_BOOKS")
                row.update(totals=list(EXPECTED), repeat_added=0,
                           after_sha256=book_hashes(after["raw"]),
                           other_axes=prior.shared.unchanged_other_axes(state, after))
        row["three_files_checked"] = True
        trials.append(row)
    return trials


def fixture_negatives(state, record, base):
    FIXTURE.mkdir(exist_ok=True)
    ctl, journal = copy_to(Path(mkdtemp(prefix="negative-", dir=FIXTURE)), state["raw"])
    months = record["months"]
    reports = {p: {"independent_cases": 2916, "difference_count": 0} for p in PERIODS}
    keys = sum(KEYS.values())
    commits = {p: list(range(64)) for p in PERIODS}
    check_measurements(months, reports, commits, keys, SAMPLES, 0)
    wrong_month = {PERIODS[0]: months[PERIODS[0]], "PRIVATE_WRONG_PERIOD": months[PERIODS[1]]}
    short = reports | {PERIODS[1]: {"independent_cases": 2915, "difference_count": 0}}
    checks = [
        reject(lambda: check_measurements(wrong_month, reports, commits, keys, SAMPLES, 0), "WRONG_WAVE18_MONTHS"),
        reject(lambda: T.v1.changes(ctl, deepcopy(state), [record | {"months": wrong_month}]), "NEW_RECORD_PERIODS"),
        reject(lambda: check_measurements(months, short, commits, keys, SAMPLES, 0), "INCOMPLETE_WAVE18_SAMPLES"),
    ]
    with L.writer(journal):
        for name in L.NAMES:
            fixture_file = ctl / (name + ".edited")
            original = L.read(ctl / name)
            L.durable(fixture_file, original + b" ")
            os.replace(fixture_file, ctl / name)
            edited = raw_book(ctl)
            drifted = state | {"raw": edited}
            checks.append(reject(lambda: fixture_txn(record)(ctl, journal, drifted, [record], before_replace=lambda _: None),
                                 "FROZEN_BOOK_MOVED:" + name))
            require(raw_book(ctl) == edited and not (journal / "active.json").exists(), "DRIFT_MUTATED_COPY")
            L.durable(fixture_file, original)
            os.replace(fixture_file, ctl / name)
        require(raw_book(ctl) == state["raw"], "PRIVATE_COPY_NOT_RESTORED")
        txn = fixture_txn(record)
        require(txn(ctl, journal, state, [record], before_replace=lambda _: None) == [TASK], "FIRST_PRIVATE_SUBMISSION_MISSING")
        after = T.N["read_ledger"](ctl, base)
        require(txn(ctl, journal, after, [record], before_replace=lambda _: None) == [], "REPEAT_SUBMISSION_WROTE")
        altered = record | {"structure_keys": keys + 1}
        require(after["index"]["pairs"][TASK] == record, "PRIVATE_RECORD_READBACK_MISMATCH")
        checks.append(reject(lambda: fixture_txn(altered)(ctl, journal, after, [altered], before_replace=lambda _: None), "PRIVATE_CONFLICTING_REPEAT"))
        require(raw_book(ctl) == after["raw"], "CONFLICT_WROTE_PRIVATE_BOOKS")
    return checks


def prior_readback(state):
    stage, _, _, _, refs = input_evidence()
    formal = w.source.bound(refs["prior_formal"])
    native = w.source.bound(refs["prior_terminal"])
    release = w.source.bound(refs["prior_release"])
    entry = state["index"]["pairs"][prior.TASK]
    event, = (row for line in state["raw"][L.EVENTS].splitlines() if prior.TASK.encode() in line
              and (row := json.loads(line)).get("task_id") == prior.TASK and row["event"] == L.EVENT)
    require(formal["added"] == [prior.TASK] and formal["repeat_added"] == 0 and formal["formal_index"]
            == stage["baseline"]["fiscal_index"] and (formal["official_months"], formal["official_keys"]) == BASELINE
            and formal["actual_native_terminal"] == refs["prior_terminal"]
            and native["production_verification"] == entry["recovery"]["verification"]
            and native["parent_exit_code"] == 0 and native["fixed_differences"] == 0
            and all(row["exit_code"] == 0 for row in native["native"].values())
            and w.source.bound(native["parent_actual_wait"])["native_exit"] == 0
            and release["closed"] is release["acquired"] is True
            and release["native_parent_wait"] == native["parent_actual_wait"]
            and {k: release[k] for k in stage["shared_lock"]} == stage["shared_lock"]
            and event["standalone_recovery"] == entry["recovery"]
            and event["accepted_keys"] == BASELINE[1] and event["added_keys"] == 768_366,
            "WAVE17_FORMAL_PREDECESSOR_MISMATCH")
    return {"status": formal["status"], "formal_receipt": refs["prior_formal"], "native": refs["prior_terminal"],
            "exclusive_release": refs["prior_release"], "exactly_one_acceptance_event": True,
            "recovery_identity": entry["recovery"]["independent_recovery_identity"]}


def commands():
    cwd = shlex.quote(str(A.ROOT))
    python = shlex.quote(str(A.PYTHON))
    script = shlex.quote(str(Path(__file__)))
    native = shlex.quote(str(w.CODE))
    return {
        "read_only_terminal": f"cd {cwd} && {python} -B {native} terminal-readback",
        "main_controller_only_release": f"cd {cwd} && {python} -B {native} controller-release",
        "private_real_receipt_review": f"cd {cwd} && {python} -B {script} review",
        "main_controller_only_post": f"cd {cwd} && {python} -B {script} post "
        f"\"$(shasum -a 256 {shlex.quote(str(BINDING))} | cut -d ' ' -f 1)\" "
        f"\"$(shasum -a 256 {shlex.quote(str(REVIEW))} | cut -d ' ' -f 1)\"",
    }


def preflight():
    stage, admission, launch, compute_id, refs = input_evidence()
    context = load_context()
    base = context["base"]
    state = read_baseline(base)
    wave17 = prior_readback(state)
    frozen_copy = FIXTURE / "admission-baseline" / "control"
    if not frozen_copy.exists():
        copy_to(frozen_copy.parent, state["raw"])
    require(raw_book(frozen_copy) == state["raw"], "PRIVATE_BASELINE_COPY_MISMATCH")
    record = fixture_candidate(base)
    negative = fixture_negatives(state, record, base)
    trials = rehearse("fixture", state, record, fixture_txn(record), base)
    require(read_baseline(base)["raw"] == state["raw"], "FORMAL_BOOKS_CHANGED_DURING_PRIVATE_PREVIEW")
    pending = missing()
    view = {
        "status": "PRIVATE_PRECHECK_PASSED_WAITING_FOR_REAL_WAVE18_TERMINALS" if pending else
                  "PRIVATE_PRECHECK_PASSED_REAL_TERMINALS_READY_FOR_SEPARATE_REVIEW",
        "scope": TASK, "chat": os.environ.get("CODEX_THREAD_ID"), "controller": OWNER, "at": A.now(),
        "actual_launch": {"parent_pid": launch["pid"], "dispatcher_pid": launch["dispatcher_pid"],
                          "compute_pid": compute_id["pid"], "admitted_at": admission["at"],
                          "controller_issuer": OWNER, "same_lock_stat": stage["shared_lock"],
                          "parent_alive_at_readback": A.process_identity(launch["pid"]) == tuple(launch["identity"]),
                          "compute_alive_at_readback": A.process_identity(compute_id["pid"]) ==
                              (compute_id["pgid"], compute_id["start_identity"])},
        "official_before": {"months": BASELINE[0], "keys": BASELINE[1],
                            "files": stage["baseline"]["fiscal_transaction_files"], "wave17": wave17},
        "expected_after_real_adoption": {"months": EXPECTED[0], "keys": EXPECTED[1],
            "buckets": dict.fromkeys(PERIODS, 64), "keys_in_scope": KEYS, "fixed_samples": SAMPLES},
        "input_hashes": refs, "frozen_B_hashes_from_staging_only": stage["expected"],
        "private_110_month_baseline_copy": {name: pin(frozen_copy / name) for name in L.NAMES},
        "clickup_follow_up": {"function": "02:F03-03", "task_id": "14znrcgtw53", "controller_only": True},
        "private_only": {"fixture_origin": record["result_origin"], "synthetic_counts_only": True,
            "native_exit_files_fabricated": False, "negative_results": negative, "crash_and_recovery": trials},
        "missing_real_receipts": pending, "commands": commands(),
        "real_terminal_and_payload_attestation": False, "formal_posted": False, "official_added": 0,
        "production_lock_opened_or_acquired": False, "production_dispatched": False,
        "b_sample_bodies_read_before_native_final": False, "future_period_value_bodies_read": False,
        "experience": {"release": "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                       "revision": 1, "applied": ["BASE-RESPONSE-STYLE"]},
    }
    return save(RESULT, view)


def review():
    observed = terminal()
    context = load_context()
    base = context["base"]
    state = read_baseline(base)
    stage, _, _, _, refs = input_evidence()
    require(base["nodes"][TASK]["identity"] == stage["baseline"]["task_identity"], "ACTIVE_QUEUE_IDENTITY_CHANGED")
    require(prior_readback(state)["recovery_identity"] == stage["baseline"]["prior_pair_formal_identity"],
            "WAVE17_FORMAL_IDENTITY_CHANGED")
    identities = stage["baseline"]["previously_accepted"]
    require({task: state["index"]["pairs"][task]["recovery"]["independent_recovery_identity"]
             for task in PRIOR} == identities, "PRIOR_FISCAL_RECOVERIES_CHANGED")
    terminal_ref = save(TERMINAL, observed)
    binding = save(BINDING, {
        "task_id": TASK, "task_identity": base["nodes"][TASK]["identity"], "scope": list(PERIODS),
        "frozen_keys": sum(KEYS.values()), "verification": observed["production_verification"],
        "terminal": terminal_ref, "policy": stage["policy"], "original_inputs": refs,
        "current_fiscal_index": stage["baseline"]["fiscal_index"],
        "lock_device": stage["shared_lock"]["device"], "lock_inode": stage["shared_lock"]["inode"],
        "prior_formal_receipts": {key: pin(path) for key, path in PRIOR.items()},
        "prior_recovery_identities": identities,
    })
    adapter, record, txn = real_candidate(base)
    prior.shared.real_source_recheck(adapter, context, state, record)
    trials = rehearse("real", state, record, txn, base)
    require(read_baseline(base)["raw"] == state["raw"], "FORMAL_BOOKS_CHANGED_DURING_REAL_REVIEW")
    preview = save(REVIEW, {"status": "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE18_EVIDENCE",
                   "scope": TASK, "binding": binding, "driver": refs["candidate_driver"], "journal": refs["journal_code"],
                   "original_terminals": terminal_ref, "baseline_sha256": book_hashes(state["raw"]),
                   "before": list(BASELINE), "after": list(EXPECTED),
                   "private_trials": trials, "official_added": 0})
    return {"review": preview, "binding": binding, "post_argv": [str(A.PYTHON), "-B", str(Path(__file__)),
            "post", binding["sha256"], preview["sha256"]]}


def post(binding_sha, review_sha):
    require(os.environ.get("CODEX_THREAD_ID") == OWNER, "MAIN_CONTROLLER_CHAT_ONLY")
    require(pin(BINDING)["sha256"] == binding_sha and pin(REVIEW)["sha256"] == review_sha,
            "EXACT_REVIEW_AND_BINDING_DIGEST_REQUIRED")
    proof = A.read(REVIEW)
    observed = terminal()
    require(proof["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE18_EVIDENCE"
            and proof["scope"] == TASK and proof["binding"] == pin(BINDING)
            and A.checked(proof["original_terminals"]) == TERMINAL
            and w.source.bound(proof["original_terminals"]) == observed
            and proof["driver"] == pin(Path(__file__)) and proof["journal"] == pin(Path(L.__file__)),
            "ACTUAL_WAVE18_REVIEW_REQUIRED")
    trials = proof["private_trials"]
    require([row["case"] for row in trials] == ["event", "progress", "foreign_hash"]
            and all(row["repeat_added"] == 0 and row["recovered"] == [TASK] for row in trials[:2])
            and trials[2]["rejected"] == "OFFICIAL_EXPORT_RECOVERY_CONFLICT", "PRIVATE_RECOVERY_REVIEW_REQUIRED")
    for row in trials:
        wait = w.source.bound(row["private_child_wait"])
        marker = w.source.bound(wait["interruption"])
        require(wait["returncode"] == -signal.SIGKILL and wait["pid"] == marker["pid"]
                and marker["role"] == "real" and marker["file"] == row["boundary"]
                and Path(marker["journal"]).is_relative_to(FIXTURE), "PRIVATE_RECOVERY_EVIDENCE_DRIFT")
    expected = {key: ref["sha256"] for key, ref in input_evidence()[0]["baseline"]["fiscal_transaction_files"].items()}
    require(proof["baseline_sha256"] == expected, "REVIEW_PREDECESSOR_BASELINE_MISMATCH")
    context = load_context()
    base = context["base"]
    adapter, record, txn = real_candidate(base)
    final_path = HOME / "FORMAL_ACCEPTANCE.json"
    frozen = T.N["read_ledger"](FIXTURE / "admission-baseline/control", base)
    check_baseline(frozen)
    replay = []
    with L.writer(JOURNAL):
        active = JOURNAL / "active.json"
        if active.exists():
            journal = A.read(active)
            staged_state = adapter.read_ledger(T, JOURNAL / "staging", base)
            prior.shared.original.compare(frozen, staged_state["raw"], [TASK], [record])
            require(journal["tasks"] == [TASK] and journal["before"] == expected
                    and journal["after"] == book_hashes(staged_state["raw"])
                    and staged_state["index"]["pairs"].get(TASK) == record
                    and prior.shared.totals(staged_state) == EXPECTED, "FOREIGN_ACTIVE_JOURNAL_PRESERVE")
            pins = prior.shared.real_source_recheck(adapter, context, staged_state, record)
            replay = L.recover(CTL, JOURNAL, before_replace=lambda _: T.recheck(pins))
        before = adapter.read_ledger(T, CTL, base)
        existing = before["index"]["pairs"].get(TASK)
        if existing is None:
            check_baseline(before)
        else:
            require(existing == record and prior.shared.totals(before) == EXPECTED,
                    "WAVE18_REPEAT_CONFLICT_OR_BASELINE_MOVED")
        pins = prior.shared.real_source_recheck(adapter, context, before, record)
        added = txn(CTL, JOURNAL, before, [record], before_replace=lambda _: T.recheck(pins))
        after = adapter.read_ledger(T, CTL, base)
        if added:
            prior.shared.original.compare(before, after["raw"], added, [record])
        require(prior.shared.totals(after) == EXPECTED and after["index"]["pairs"][TASK] == record
                and txn(CTL, JOURNAL, after, [record], before_replace=lambda _: None) == [] and raw_book(CTL) == after["raw"]
                and not active.exists(), "OFFICIAL_WAVE18_READBACK_OR_REPEAT_MISMATCH")
        other_axes = prior.shared.unchanged_other_axes(before, after)
        if final_path.is_file():
            receipt = A.read(final_path)
            require(not (added or replay) and receipt["formal_index"] == pin(CTL / L.INDEX),
                    "EXISTING_FORMAL_RECEIPT_MISMATCH")
            return {"receipt": pin(final_path), "added": [], "repeat_added": 0}
        prior.shared.original.compare(frozen, after["raw"], [TASK], [record])
        return save(final_path, {"status": "PASS_FISCAL_201902_201903_OFFICIAL", "scope": TASK, "task": TASK,
                    "at": A.now(), "added": [TASK], "invocation_added": added, "recovered": replay,
                    "keys_this_pair": sum(KEYS.values()),
                    "samples_this_pair": SAMPLES, "official_months": EXPECTED[0], "official_keys": EXPECTED[1],
                    "repeat_added": 0, "formal_index": pin(CTL / L.INDEX),
                    "original_journal_review": pin(REVIEW), "actual_native_terminal": pin(TERMINAL),
                    "other_axes_preserved": other_axes, "strict_publication_pit_verified": False,
                    "all_keys_independent_arithmetic": False})


def main(args):
    require(__debug__, "UNOPTIMIZED_PYTHON_REQUIRED")
    if args[:1] != ["post"]:
        sys.addaudithook(audit)
    match args:
        case ["preflight"]:
            return preflight()
        case ["review"]:
            return review()
        case ["interrupt", ("fixture" | "real") as role, ctl, journal, boundary]:
            return interrupt(role, Path(ctl), Path(journal), boundary)
        case ["post", binding, approved_review]:
            return post(binding, approved_review)
        case _:
            raise ValueError("USAGE_preflight_review_post_BINDING_SHA_REVIEW_SHA")


if __name__ == "__main__":
    try:
        print(json.dumps(main(sys.argv[1:]), ensure_ascii=False))
    except (ValueError, AssertionError, OSError, KeyError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(75)
