"""Replay original journal and Wave22 custody guards on isolated files only."""

from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType, ModuleType, SimpleNamespace
from unittest.mock import patch

import adopt
import custody as c


HERE = Path(__file__).resolve().parent
ENTRY = Path(__file__).resolve()
PROJECT = HERE.parents[5]
PROTECTED_CONTROL = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
PROTECTED_JOURNAL = (PROJECT / "因子研究与量化选股/本地自动流水线_2026-12-03"
                     / "validation/automatic_stage_acceptance_v1/export_work")


PROTECTED_BOOKS = {PROTECTED_CONTROL / name for name in (
    "自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json")}


def no_production_reads(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        assert path != c.LANES / "v12-heavy.lock" and path not in PROTECTED_BOOKS, ("PRODUCTION_READ", path)
        assert not path.is_relative_to(PROTECTED_JOURNAL)


sys.addaudithook(no_production_reads)
h = adopt.accepted_engine()
L = h.L
assert h.CTL == PROTECTED_CONTROL and h.JOURNAL == PROTECTED_JOURNAL
assert PROTECTED_BOOKS == {h.CTL / name for name in L.NAMES}


def guard(root):
    def audit(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if args[2] and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), ("OUTSIDE_PRIVATE_WRITE", path)
        if event in {"os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.symlink", "os.link"}:
            paths = args[:2] if event in {"os.rename", "os.symlink", "os.link"} else args[:1]
            assert all(Path(path).resolve().is_relative_to(root) for path in paths), ("OUTSIDE_PRIVATE_MUTATION", paths)
    sys.addaudithook(audit)


def rejects(call, expected):
    try:
        call()
    except (ValueError, AssertionError) as error:
        assert expected in str(error), (expected, str(error))
        return str(error)
    raise AssertionError("EXPECTED_REJECTION_" + expected)


def note(path, row):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(json.dumps(row, ensure_ascii=False) + "\n")
    return c.pin(path)


def turn(minute):
    return f"2026-12-09T02:{minute:02d}:00+11:00"


def release(lock, wait, proof, minute, *, pair=False):
    links = {"parent_actual_wait": wait, "pair_result": proof} if pair else {
        "native_parent_wait": wait, "production_verification": proof}
    return lock | links | dict(source=c.RELEASE_SOURCE, acquired=True, closed=True,
                               acquired_at=turn(minute), closed_at=turn(minute + 1))


def pair_documents(scope, lock):
    p = scope.pair
    result = note(p / "RESULT.json", dict(status="PASS_PAIR", production=True, shared_fd_closed=True, formal_write=False))
    wait = note(p / "WAIT.json", dict(source="ACTUAL_PARENT_WAIT", native_exit=0, controller_result=result, at=turn(5)))
    closed = note(p / "SAME_INODE_RELEASE.json", release(lock, wait, result, 6, pair=True))
    rows = [{"event": name, "slots": [c.MINUTES[role][0]], "effects": False, "at": turn(i)}
            for name, role, i in (("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "month", 8),
                                 ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", "daily", 9))]
    formal = note(scope.formal, dict(status=c.WAVE32_PASS, repeat_added=0, formal_write=True, counts=c.COUNTS,
                                    events=rows, parent_actual_wait=wait, pair=result, same_inode_release=closed))
    final = note(scope.follow / "FINAL_READBACK.json", dict(status=c.WAVE32_PASS, job=c.JOB,
                                                           repeat_added=0, formal_post=formal))
    books = {name: dict(private=True) for name in L.NAMES}
    plan = dict(issuer_chat=c.CONTROLLER, decision="POST_WAVE32_ACTUAL_DAILY63_2023_AND_MONTH36_2017_TOGETHER",
                formal_output=str(scope.formal), books=books,
                evidence=dict(formal_three_books_before=books, same_inode_release=closed, parent_wait=wait, pair=result))
    plan_ref = note(scope.follow / "FORMAL_PLAN.json", plan)
    grant = note(scope.wave32 / "admission/MODERATOR_WAVE32_ACTUAL_PAIR_GRANT.json", plan)
    intent = note(scope.follow / "POST_INTENT.json", dict(grant=grant, at=turn(7)))
    launch = note(scope.follow / "POST_LAUNCH.json", dict(intent=intent, pid=129, at=turn(7)))
    posted = note(scope.follow / "POST_WAIT.json", dict(launch=launch, pid=129, at=turn(9),
                                                       source="ACTUAL_PARENT_WAIT", native_exit=0))
    return dict(wave32_final=final, wave32_formal=formal, wave32_parent_wait=wait,
                wave32_same_inode_release=closed, wave32_formal_plan=plan_ref,
                wave32_formal_wait=posted, cross_release_at=turn(9))


def prior_documents(scope, lock):
    old = scope.previous
    old_home = old / "production_candidate_resume_002"
    phases = dict(compute=dict(exit_code=0), check=dict(exit_code=0))
    proof = note(old_home / "VERIFICATION.json", dict(scope=c.PREVIOUS, prespecified_differences=0,
                                                      shared_lock=lock, native=phases))
    wait = note(old_home / "controller_launch/WAIT.json",
                dict(source="ACTUAL_PARENT_WAIT", native_exit=0, at=turn(1)))
    closed = note(old_home / "controller_launch/SAME_INODE_RELEASE.json", release(lock, wait, proof, 2))
    terminal = note(old / "NATIVE_TERMINAL_READBACK.json", dict(parent_actual_wait=wait, production_verification=proof,
                    scope=c.PREVIOUS, native=phases, parent_exit_code=0, fixed_samples=c.SAMPLES,
                    keys=778248, release=closed, published_under_same_inode=lock))
    formal = note(old / "FORMAL_ACCEPTANCE.json", dict(status="PASS_FISCAL_201908_201909_OFFICIAL",
                  scope=c.PREVIOUS, official_months=c.BEFORE[0], official_keys=c.BEFORE[1], repeat_added=0,
                  added=[c.PREVIOUS], actual_native_terminal=terminal))
    return dict(official_months=c.BEFORE[0], official_keys=c.BEFORE[1], prior_formal_receipt=formal,
                prior_terminal_readback=terminal, prior_same_lock_release=closed)


def wave22_documents(scope, lock, prior, predecessor, *, code=0, check_exit=0):
    stage = note(scope.attempt / "STAGING.json", dict(scope=c.SCOPE, periods=list(c.PERIOD_KEYS),
                 expected_keys=sum(c.PERIOD_KEYS.values()), expected_samples=c.SAMPLES, baseline=prior,
                 shared_lock=lock, predecessors=predecessor, calendar={p: {"keys": k} for p, k in c.PERIOD_KEYS.items()}))
    order = note(scope.attempt / "CONTROLLER_ORDER.json", dict(shared_lock=lock))
    launch = note(scope.board / "LAUNCH.json", dict(scope=c.SCOPE, source="ACTUAL_CHILD_LAUNCH",
                  staged=stage, order=order, pid=201, identity=[201, "mock"], at=turn(10)))
    note(scope.run / "admission.json", dict(pid=201, parent_identity=[201, "mock"], staged=stage, lock_device=lock["device"],
         lock_inode=lock["inode"], predecessors=dict(controller_order_receipt=order, queue_predecessors=predecessor),
         at=turn(11)))
    phases = {}
    for ordinal, (phase, ec) in enumerate((("compute", 0), ("check", check_exit)), start=1):
        pid, begins = 201 + ordinal, 10 + ordinal * 2
        l = note(scope.run / f"{phase}.launch.json", dict(pid=pid, at=turn(begins)))
        i = note(scope.run / f"{phase}.identity.json", dict(pid=pid, ppid=201, at=turn(begins)))
        t = note(scope.run / f"{phase}.exit.json", dict(pid=pid, source="OWN_SUBPROCESS_WAIT", exit_code=ec,
                                                      at=turn(begins + 1)))
        phases[phase] = dict(pid=pid, ppid=201, exit_code=ec, started=turn(begins), exited=turn(begins + 1),
                             launch=l, identity=i, wait=t)
    proof = note(scope.attempt / "VERIFICATION.json", dict(scope=c.SCOPE, staged=stage, shared_lock=lock, native=phases,
                 keys=sum(c.PERIOD_KEYS.values()), prespecified_samples=c.SAMPLES, prespecified_differences=0, at=turn(16),
                 verification_published_under_shared_flock=True,
                 structure={p: {"keys": k} for p, k in c.PERIOD_KEYS.items()},
                 independent_month_reports={p: dict(independent_cases=2916, difference_count=0) for p in c.PERIOD_KEYS}))
    wait = note(scope.board / "WAIT.json", dict(scope=c.SCOPE, pid=201, source="ACTUAL_PARENT_WAIT", native_exit=code,
                                               launch=launch, at=turn(17)))
    closed = note(scope.board / "SAME_INODE_RELEASE.json", release(lock, wait, proof, 18))
    return note(scope.board / "NATIVE_TERMINAL_READBACK.json", dict(status=c.TERMINAL_PASS, scope=c.SCOPE, release=closed,
                parent_actual_wait=wait, parent_exit_code=0, published_under_same_inode=lock, native=phases,
                production_verification=proof, keys=sum(c.PERIOD_KEYS.values()), fixed_samples=c.SAMPLES))


def gate_trials(root):
    scope = c.Scope(root / "attempt-001", root / "wave32", root / "prior")
    lock = dict(path=str(root / "fixture-heavy"), device=91, inode=171)
    terminal = scope.board / "NATIVE_TERMINAL_READBACK.json"
    call = lambda: c.native_chain(scope)
    result = {"absent_parent": rejects(call, "WAIT_FOR_ORIGINAL_RECEIPT")}
    prior = prior_documents(scope, lock)
    wave = pair_documents(scope, lock)
    predecessor = wave | {"original_inode": lock}
    native_ref = wave22_documents(scope, lock, prior, predecessor, code=17)
    result["parent_exit17"] = rejects(call, "ACTUAL_PARENT_FAILED")
    wave22_documents(scope, lock, prior, predecessor, check_exit=11)
    result["phase_b_exit11"] = rejects(call, "ACTUAL_CHECK_FAILED")
    wave22_documents(scope, lock, prior, predecessor | {"wave32_formal": prior["prior_formal_receipt"]})
    result["old_formal"] = rejects(call, "WAVE32_PREDECESSOR_RECEIPT_DRIFT:wave32_formal")
    wave22_documents(scope, lock, prior, predecessor | {"original_inode": lock | {"inode": 170}})
    result["wrong_inode"] = rejects(call, "CUSTODY_OR_SEQUENCE")
    native_ref = wave22_documents(scope, lock, prior, predecessor)
    result["isolated_positive"] = call()["native_readback"] == native_ref
    row = c.read(terminal)
    terminal.unlink()
    result["absent_native_final"] = rejects(call, "WAIT_FOR_ORIGINAL_RECEIPT")
    note(terminal, row | {"release": wave["wave32_same_inode_release"]})
    result["foreign_release"] = rejects(call, "ORIGINAL_NATIVE_READBACK_DRIFT")
    note(terminal, row)
    post = scope.follow / "POST_WAIT.json"
    note(post, c.read(post) | {"native_exit": 11})
    result["wave32_formal_parent_exit11"] = rejects(call, "WAVE32_ACTUAL_FORMAL_PARENT_EXIT_REQUIRED")
    return result


def frozen118():
    review = c.read(adopt.WAVE21 / "INDEPENDENT_REVIEW.json")
    trial = review["private_trials"][0]
    wait = Path(trial["private_child_wait"]["path"])
    assert c.pin(wait) == trial["private_child_wait"] and c.read(wait)["returncode"] == -signal.SIGKILL
    control = wait.parent / "control"
    snapshot = h.T.N["read_ledger"](control, h.load_context()["base"])
    assert h.book_hashes(snapshot["raw"]) == trial["after_sha256"]
    assert h.prior.shared.totals(snapshot) == c.BEFORE
    return control, snapshot["raw"]


def record_for():
    identity = h.load_context()["base"]["nodes"][c.SCOPE]["identity"]
    return {"task_id": c.SCOPE, "identity": identity,
            "months": {period: {"keys": keys, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                       for period, keys in c.PERIOD_KEYS.items()},
            "structure_keys": sum(c.PERIOD_KEYS.values()), "prespecified_numeric_cases": c.SAMPLES,
            "sqlite_result_identity": None, "result_origin": "PRIVATE_TRANSACTION_FIXTURE_ONLY", "effects": False}


def transaction(root, record):
    # Identical transaction engine and candidate-record guard used by the Wave21 isolated rehearsal.
    def changes(ctl, state, records):
        assert ctl.is_relative_to(root) and records == [record]
        old = state["index"]["pairs"].get(c.SCOPE)
        assert old is None or old == record, "PRIVATE_CONFLICTING_REPEAT"
        if old is None:
            assert h.prior.shared.totals(state) == c.BEFORE
        return h.T.v1.changes(ctl, deepcopy(state), records)
    return FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})


def crash(root, boundary):
    assert root.is_relative_to(HERE) and root.parent.name.startswith("verification-")
    guard(root)
    base = h.load_context()["base"]
    ctrl, journal = root / "control", root / "journal"
    state = h.T.N["read_ledger"](ctrl, base)
    record = record_for()
    with L.writer(journal):
        def cut(name):
            if name == boundary:
                assert os.getpid() == os.getpgid(0)
                note(root / "CUT.json", dict(pid=os.getpid(), boundary=boundary))
                os.kill(os.getpid(), signal.SIGKILL)
        transaction(root, record)(ctrl, journal, state, [record], before_replace=cut)
    raise AssertionError("PRIVATE_CRASH_BOUNDARY_MISSING")


def recovery(root, baseline):
    base = h.load_context()["base"]
    result = {}
    for mode, boundary in (("event", L.EVENTS), ("progress", L.PROGRESS), ("foreign", L.PROGRESS)):
        copy = root / mode
        control, journal = copy / "control", copy / "journal"
        control.mkdir(parents=True)
        for name, raw in baseline.items():
            L.durable(control / name, raw)
        child = subprocess.Popen([sys.executable, "-B", str(ENTRY), "crash", str(copy), boundary],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        out, err = child.communicate(timeout=25)
        assert child.returncode == -signal.SIGKILL, (out, err)
        assert c.read(copy / "CUT.json") == dict(pid=child.pid, boundary=boundary)
        active = journal / "active.json"
        partial = c.read(active)
        assert partial["tasks"] == [c.SCOPE]
        assert h.book_hashes(h.raw_book(control)) == partial["before"] | {
            n: partial["after"][n] for n in L.NAMES[:L.NAMES.index(boundary)]}
        with L.writer(journal):
            if mode == "foreign":
                changed = control / "test-foreign"
                L.durable(changed, L.read(control / L.PROGRESS) + b" ")
                os.replace(changed, control / L.PROGRESS)
                before = h.raw_book(control)
                result[mode] = rejects(lambda: L.recover(control, journal), "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                assert h.raw_book(control) == before and c.read(active) == partial
                continue
            assert L.recover(control, journal) == [c.SCOPE]
            state = h.T.N["read_ledger"](control, base)
            record = record_for()
            assert h.prior.shared.totals(state) == c.AFTER and state["index"]["pairs"][c.SCOPE] == record
            assert transaction(copy, record)(control, journal, state, [record], before_replace=lambda _: None) == []
            assert h.raw_book(control) == state["raw"] and not active.exists()
            events = [json.loads(line) for line in state["raw"][L.EVENTS][len(baseline[L.EVENTS]):].splitlines()]
            assert len(events) == 1 and events[0]["task_id"] == c.SCOPE == record["task_id"]
            assert (events[0]["added_keys"], events[0]["accepted_keys"], events[0]["prespecified_numeric_cases"]) == (
                sum(c.PERIOD_KEYS.values()), c.AFTER[1], c.SAMPLES)
            original_progress, updated_progress = (json.loads(raw[L.PROGRESS]) for raw in (baseline, state["raw"]))
            assert {key: value for key, value in original_progress.items() if key not in (L.AXIS, "at")} == {
                key: value for key, value in updated_progress.items() if key not in (L.AXIS, "at")}
            result[mode] = dict(native_exit=child.returncode, pid=child.pid, expected_boundary=boundary,
                                totals=c.AFTER, fiscal_events_appended=1, repeat_added=0,
                                hashes=h.book_hashes(state["raw"]), other_axes_equal=True)
    return result


def existing_readback(root, control):
    base = h.load_context()["base"]
    native = c.Scope(root / "attempt-002")
    production = note(native.attempt / "VERIFICATION.json", {"private_fixture": True})
    terminal = note(root / "NATIVE_TERMINAL_READBACK.json", {"production_verification": production})
    review = note(root / "INDEPENDENT_REVIEW.json", {"private_fixture": True})
    path = root / "FORMAL_ACCEPTANCE.json"
    row = dict(status=adopt.FORMAL_PASS, scope=c.SCOPE, task=c.SCOPE,
               official_months=c.AFTER[0], official_keys=c.AFTER[1], keys_this_pair=sum(c.PERIOD_KEYS.values()),
               samples_this_pair=c.SAMPLES, original_journal_review=review, actual_native_terminal=terminal,
               added=[c.SCOPE], repeat_added=0, formal_index=c.pin(control / L.INDEX))
    note(path, row)
    before = h.raw_book(control)
    adapter = SimpleNamespace(read_ledger=lambda target, ctl, ctx: target.N["read_ledger"](ctl, ctx))
    context = {"CTL": control, "JOURNAL": control.with_name("journal"), "L": L, "T": h.T, "prior": h.prior,
               "load_context": lambda: {"base": base}, "real_candidate": lambda _: (adapter, record_for(), None),
               "raw_book": h.raw_book}
    with patch.object(adopt, "HERE", root):
        first = adopt.already_formal({"verification": production}, native, context)
        assert adopt.already_formal({"verification": production}, native, context) == first
        assert first["read_back_three_books"] and first["added"] == [] and first["repeat_added"] == 0
        failed = rejects(lambda: adopt.already_formal({"verification": terminal}, native, context),
                         "EXISTING_FORMAL_RECEIPT_WRONG_NATIVE_OWNER")
    assert h.raw_book(control) == before
    return {"idempotent_readback": first, "wrong_native_owner": failed}


FIXTURE_REVIEW = r'''
import json
from hashlib import sha256
from pathlib import Path
import sys

home = Path(__file__).parent
assert sys.argv[1:] == ["attempt-002", "review"]
with (home / "REVIEW_COUNT.txt").open("a") as out:
    out.write("one\n")
print("INDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES")
print("OUTPUT_CLOSURE_128_COMMITS_896_PARQUET 779868")
if (home / "FAIL").is_file():
    raise SystemExit(11)
def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())
def note(path, row):
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(row))
    return pin(path)
scope = "fiscal162.201910.201911"
verify = note(home / "attempt-002/VERIFICATION.json", dict(fixture=True))
terminal = note(home / "NATIVE_TERMINAL_READBACK.json", dict(scope=scope, production_verification=verify,
                parent_exit_code=0, fixed_samples=5832))
binding = note(home / "ADOPTION_BINDING.json", dict(task_id=scope, scope=["201910", "201911"], frozen_keys=779868,
               verification=verify, terminal=terminal))
note(home / "INDEPENDENT_REVIEW.json", dict(status="PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE22_EVIDENCE",
     scope=scope, original_terminals=terminal, binding=binding, driver=pin(Path(__file__)), official_added=0))
print(json.dumps(dict(post_argv=["UNTRUSTED", "DO_NOT_EXECUTE"])))
print("PRIVATE_REVIEW_END")
'''


def mixed_output(root):
    cases = {}
    for name in ("success", "failure"):
        area = root / name
        area.mkdir(parents=True)
        runner = area / "stub.py"
        runner.write_text(FIXTURE_REVIEW)
        scope = c.Scope(area / "attempt-002")
        with patch.object(adopt, "HERE", area), patch.object(adopt, "DRIVER", runner):
            if name == "failure":
                (area / "FAIL").touch()
                run = lambda: adopt.review_once(scope, sys.executable)
                cases[name] = [rejects(run, "ORIGINAL_REVIEW_FAILED"), rejects(run, "NO_AUTOMATIC_RETRY")]
                assert c.read(area / "REVIEW_PROCESS_WAIT.json")["native_exit"] == 11
            else:
                planned = adopt.review_once(scope, sys.executable)
                assert planned == adopt.review_once(scope, sys.executable)
                assert planned == [sys.executable, "-B", str(runner), "attempt-002", "post", *[
                    c.pin(area / target)["sha256"] for target in ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json")]]
                assert "UNTRUSTED" in (area / "review.stdout").read_text()
                cases[name] = dict(cmd_only_from_disk=True, actual_exit=c.read(area / "REVIEW_PROCESS_WAIT.json")["native_exit"])
        assert (area / "REVIEW_COUNT.txt").read_text().splitlines() == ["one"]
    return cases


def main():
    if sys.argv[1:2] == ["crash"]:
        return crash(Path(sys.argv[2]), sys.argv[3])
    root = Path(mkdtemp(dir=HERE, prefix="verification-"))
    guard(root)
    source, baseline = frozen118()
    source_hash = h.book_hashes(baseline)
    compiled = adopt.rebound_source(h.source)
    compile(compiled, str(adopt.DRIVER), "exec")
    code = adopt.load("_verify_wave22_native_candidate", c.NATIVE / "controller.py")
    names = {}
    for name, (number, command) in adopt.ATTEMPTS.items():
        entry = ModuleType("_fixture_w22_" + name.replace("-", "_"))
        sys.modules[entry.__name__] = entry
        runtime, _ = code.phase_runtime(vars(entry), c.NATIVE / command, number)
        assert runtime["HOME"] == c.NATIVE / name and runtime["SCOPE"] == c.SCOPE
        assert sys.modules[runtime["terminal_readback"].__globals__["__name__"]] is entry
        names[name] = {key: str(runtime[key]) for key in ("HOME", "BOARD", "RUN", "CODE")}
    old = adopt.WAVE21
    previous = c.read(old / "NATIVE_TERMINAL_READBACK.json")
    prior_refs = dict(prior_formal_receipt=c.pin(old / "FORMAL_ACCEPTANCE.json"),
                      prior_terminal_readback=c.pin(old / "NATIVE_TERMINAL_READBACK.json"),
                      prior_same_lock_release=previous["release"])
    prior_closed = c.prior_fiscal(c.Scope(c.NATIVE / "attempt-001"), prior_refs, previous["published_under_same_inode"])
    transactions = recovery(root, baseline)
    return note(root / "VERIFICATION.json", dict(
        status="PASS_PRIVATE_WAVE22_CUSTODY_AND_ORIGINAL_THREE_BOOK_RECOVERY",
        verification_boundary="private receipts and crash children; archived Wave21 private output as baseline",
        baseline=list(c.BEFORE), expected=list(c.AFTER), keys_by_month=c.PERIOD_KEYS, fixed_samples=c.SAMPLES,
        source_control=str(source), archived_private_three_sha256=source_hash, attempts=names,
        real_fiscal118_receipts=prior_refs, real_fiscal118_inode_closed_at=prior_closed,
        gates=gate_trials(root / "receipt_fixture"), transactions=transactions,
        reread_existing=existing_readback(root / "existing_receipt", root / "event/control"),
        review=mixed_output(root / "stdout"),
        accepted_adoption=c.pin(adopt.PRIOR_ADOPTION), candidate=c.pin(adopt.DRIVER),
        custody=c.pin(Path(c.__file__)), verifier=c.pin(ENTRY), native_controller=c.pin(Path(code.__file__)),
        accepted_transformed_source=sha256(compiled.encode()).hexdigest(), production_lock_opened=False,
        formal_read=False, formal_write=False, authorization_issued=False, native_production_started=False))


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False))
