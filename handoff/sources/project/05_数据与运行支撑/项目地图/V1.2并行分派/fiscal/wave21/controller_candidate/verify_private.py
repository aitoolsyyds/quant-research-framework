"""Prove the Wave21 read-only and original journal paths without starting fiscal A."""

from contextlib import contextmanager
from copy import deepcopy
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import follow_adoption as follow
import wave21_adopt as adopt
import wave21_run as work


ROOT, A, L = work.ROOT, work.A, adopt.L
ENTRY = Path(__file__).resolve()


@contextmanager
def audit_private(root):
    active = True
    def audit(event, args):
        if not active:
            return
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != A.HEAVY, "PRIVATE_VERIFICATION_OPENED_PRODUCTION_HEAVY_LOCK"
            flags = args[2] or 0
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), ("OUTSIDE_PRIVATE_TEST", path)
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.link", "os.rename", "os.symlink"):
            names = args[:2] if event in ("os.link", "os.rename", "os.symlink") else args[:1]
            assert all(Path(name).resolve().is_relative_to(root) for name in names), ("OUTSIDE_PRIVATE_TEST", names)
    sys.addaudithook(audit)
    try:
        yield
    finally:
        active = False


def rejects(operation, expected):
    try:
        operation()
    except (AssertionError, ValueError) as error:
        assert expected in str(error), str(error)
        return str(error)
    raise AssertionError("REJECTION_REQUIRED:" + expected)


FIXTURE_REVIEW = r"""
from hashlib import sha256
import json
from pathlib import Path
import sys

here = Path(__file__).resolve().parent
def pin(path):
    data = path.read_bytes()
    return dict(path=str(path), bytes=len(data), sha256=sha256(data).hexdigest())
def save(name, row):
    path = here / name
    path.write_text(json.dumps(row), encoding="utf-8")
    return pin(path)

assert sys.argv[1:] == ["review"]
with (here / "call_count.jsonl").open("a") as out:
    out.write(json.dumps({"invocation": 1}) + "\n")
print("INDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES")
print("OUTPUT_CLOSURE_128_COMMITS_896_PARQUET 778248")
if (here / "fail_before_receipt").exists():
    raise SystemExit(11)
scope = "fiscal162.201908.201909"
verified = save("fixture_producer_result.json", {"fixture": True})
terminal = save("NATIVE_TERMINAL_READBACK.json", dict(scope=scope, production_verification=verified,
                  parent_exit_code=0, fixed_samples=5832))
binding = save("ADOPTION_BINDING.json", dict(task_id=scope, scope=["201908", "201909"], frozen_keys=778248,
                                            verification=verified, terminal=terminal))
save("INDEPENDENT_REVIEW.json", dict(status="PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE21_EVIDENCE",
     scope=scope, binding=binding, original_terminals=terminal, driver=pin(Path(__file__)), official_added=0))
print(json.dumps({"post_argv": ["WRONG", "DO_NOT_EXECUTE_STDOUT"]}))
print("PRIVATE_REVIEW_END")
"""


def mixed_stdout(root):
    rows = {}
    for case in ("fresh_mixed", "already_reviewed", "failed_review"):
        fixture = root / case
        fixture.mkdir()
        entry = fixture / "fixture_adopt.py"
        entry.write_text(FIXTURE_REVIEW)
        if case == "already_reviewed":
            subprocess.run([sys.executable, "-B", str(entry), "review"], capture_output=True, check=True)
            assert not (fixture / "REVIEW_INVOCATION.json").exists()
        if case == "failed_review":
            (fixture / "fail_before_receipt").touch()
            failure = rejects(lambda: follow.review_once(fixture, entry, sys.executable), "ORIGINAL_REVIEW_FAILED")
            repeated = rejects(lambda: follow.review_once(fixture, entry, sys.executable), "NO_AUTOMATIC_RETRY")
            assert A.read(fixture / "REVIEW_PROCESS_WAIT.json")["native_exit"] == 11
            rows[case] = dict(failure=failure, repeat=repeated)
        else:
            first = follow.review_once(fixture, entry, sys.executable)
            assert first[0:4] == [sys.executable, "-B", str(entry), "post"]
            assert first[4:] == [A.pin(fixture / name)["sha256"] for name in
                                 ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json")]
            assert follow.review_once(fixture, entry, sys.executable) == first
            rows[case] = dict(command_from_files=True)
        assert len((fixture / "call_count.jsonl").read_bytes().splitlines()) == 1
        rows[case]["child_review_calls"] = 1
    stdout = root / "fresh_mixed/review.stdout"
    raw = stdout.read_text()
    assert "DO_NOT_EXECUTE_STDOUT" in raw and raw.rstrip().endswith("PRIVATE_REVIEW_END")
    assert rejects(lambda: json.loads(raw), "Expecting value")
    assert rejects(lambda: json.loads(raw.strip().splitlines()[-1]), "Expecting value")
    rows["mixed_stdout_both_old_parsers_fail"] = True
    return rows


def historical_pair_and_rejections(root):
    h = work.handoff
    monthly = h.MONTH.with_name("wave30")
    accepted = monthly / "accepted_native_pair"
    release_ref = A.pin(accepted / "SAME_INODE_RELEASE.json")
    release = A.read(accepted / "SAME_INODE_RELEASE.json")
    shared = {key: release[key] for key in ("path", "device", "inode")}
    refs = dict(pair_wait=release["parent_actual_wait"], pair_result=release["pair_result"],
                pair_release=release_ref, pair_formal=A.pin(accepted / "FORMAL_POST.json"))
    manifest = root / "stale_refs.json"
    follow.note(manifest, {**refs, "cross_release": release_ref})
    with patch.object(h, "REFS", manifest):
        stale = rejects(lambda: h.predecessor({"shared_lock": shared, "open_descriptor_pids": []}), "STALE_OR_FOREIGN")
    with (patch.object(h, "MONTH", monthly), patch.object(h, "DAILY_SCOPE", "other39-daily6.61.2023"),
          patch.object(h, "MONTH_SCOPE", "month61.31.2017"),
          patch.object(h, "SCOPES", {"daily": ("other39-daily6.61.2023", 62598, 72),
                                    "month": ("month61.31.2017", 27267, 1464)})):
        verified = h.pair_terminal(refs, shared, "2000-01-01T00:00:00+00:00")
        wrong_inode = rejects(lambda: h.pair_terminal(refs, shared | {"inode": 1}, "2000-01-01T00:00:00+00:00"),
                              "EXACT_PARENT_CLOSURE")
        wrong_order = rejects(lambda: h.pair_terminal(refs, shared, "2099-01-01T00:00:00+00:00"),
                              "CROSS_SEQUENCE_REQUIRED")
    bad_release = root / "SAME_INODE_RELEASE.json"
    fake_ref = follow.note(bad_release, release | {"closed": False})
    false_release = rejects(lambda: h.release(fake_ref, (root,), ("SAME_INODE_RELEASE.json",), shared,
                            refs["pair_wait"], refs["pair_result"], release["closed_at"], pair=True),
                            "EXACT_SAME_INODE_RELEASE_REQUIRED")
    return dict(positive_historical_schema_only=verified, stale_live_scope=stale,
                wrong_inode=wrong_inode, reversed_clock=wrong_order, false_release=false_release)


def sealed_hashes(state):
    baseline = A.read(work.BASE)
    assert {name: L.sha(data) for name, data in state["raw"].items()} == {
        name: ref["sha256"] for name, ref in baseline["books"].items()}


def journal_crash(root, boundary):
    assert root.resolve() == root and root.is_relative_to(ROOT) and root.parent.name.startswith("private_")
    with audit_private(root):
        ctl, journal = root / "control", root / "journal"
        base = adopt.load_context()["base"]
        state = adopt.T.N["read_ledger"](ctl, base)
        sealed_hashes(state)
        with patch.object(adopt, "FIXTURE", root.parent), patch.object(adopt, "check_baseline", sealed_hashes):
            record = adopt.fixture_candidate(base)
            transaction = adopt.fixture_txn(record)
            with L.writer(journal):
                def cut(name):
                    if name == boundary:
                        follow.note(root / "CUT.json", dict(pid=os.getpid(), boundary=name))
                        os.kill(os.getpid(), signal.SIGKILL)
                transaction(ctl, journal, state, [record], before_replace=cut)
    raise AssertionError("PRIVATE_CRASH_NOT_REACHED")


def journal_recovery(root, raw):
    base = adopt.load_context()["base"]
    result = []
    for label, boundary in (("event", L.EVENTS), ("progress", L.PROGRESS), ("foreign", L.PROGRESS)):
        location = root / label
        ctl, journal = location / "control", location / "journal"
        ctl.mkdir(parents=True)
        for name, data in raw.items():
            L.durable(ctl / name, data)
        child = subprocess.Popen([sys.executable, "-B", str(ENTRY), "crash", str(location), boundary],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        stdout, stderr = child.communicate(timeout=90)
        assert child.returncode == -signal.SIGKILL, (stdout, stderr)
        assert A.read(location / "CUT.json") == dict(pid=child.pid, boundary=boundary)
        partial = A.read(journal / "active.json")
        assert partial["tasks"] == [work.SCOPE]
        before = adopt.book_hashes(adopt.raw_book(ctl))
        assert before == partial["before"] | {name: partial["after"][name]
                                             for name in L.NAMES[:L.NAMES.index(boundary)]}
        with L.writer(journal):
            if label == "foreign":
                edited = L.read(ctl / L.PROGRESS) + b" "
                foreign = ctl / "foreign_progress"
                L.durable(foreign, edited)
                os.replace(foreign, ctl / L.PROGRESS)
                rejection = rejects(lambda: L.recover(ctl, journal), "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                assert L.read(ctl / L.PROGRESS) == edited and A.read(journal / "active.json") == partial
                result.append(dict(case=label, private_native_exit=child.returncode, refusal=rejection))
                continue
            assert L.recover(ctl, journal) == [work.SCOPE]
            state = adopt.T.N["read_ledger"](ctl, base)
            assert adopt.prior.shared.totals(state) == (118, 45401796)
            with patch.object(adopt, "FIXTURE", root):
                record = adopt.fixture_candidate(base)
                transaction = adopt.fixture_txn(record)
                assert transaction(ctl, journal, state, [record], before_replace=lambda _: None) == []
            assert adopt.raw_book(ctl) == state["raw"] and not (journal / "active.json").exists()
            result.append(dict(case=label, private_native_exit=child.returncode, recovered=[work.SCOPE],
                               after=adopt.book_hashes(state["raw"]), repeat_added=0))
    return result


def queue_and_formal_guards(root, raw):
    order = root / "fake_order.json"
    follow.note(order, dict(scope="fiscal162.201906.201907", status="RELEASED_FOR_THIS_SCOPE"))
    with patch.dict(work.read_order.__globals__, {"ORDER": order}):
        missing_order = rejects(lambda: work.read_order(None), "CONTROLLER_ORDER_REQUIRED")
        stale_order = rejects(lambda: work.read_order("0" * 64), "CONTROLLER_ORDER_SHA_MISMATCH")
    base = A.read(work.BASE)
    axes = {work.MONTH_AXIS: work.handoff.SCOPES["month"][1], work.DAY_AXIS: work.handoff.SCOPES["daily"][1]}
    staged = deepcopy(base["progress"])
    for axis, delta in axes.items():
        staged[axis]["accepted_bucket_years"] += 1
        staged[axis]["accepted_keys"] += delta
    formal = dict(events=[dict(fixture_only=True, sequence=i) for i in (1, 2)],
                  counts={axis: [staged[axis]["accepted_bucket_years"], staged[axis]["accepted_keys"]] for axis in axes})
    events = raw[L.EVENTS] + b"".join((json.dumps(event) + "\n").encode() for event in formal["events"])
    candidate = raw | {L.EVENTS: events, L.PROGRESS: json.dumps(staged).encode()}
    work.check_known_appends(base, candidate, formal)
    fake_extra = rejects(lambda: work.check_known_appends(
        base, candidate | {L.EVENTS: events + b'{}\n'}, formal), "ONLY_EXACT_WAVE31_FORMAL_APPEND_ALLOWED")
    staged["FISCAL162_formal_axis_current"]["accepted_keys"] += 1
    fake_axis = rejects(lambda: work.check_known_appends(
        base, candidate | {L.PROGRESS: json.dumps(staged).encode()}, formal), "UNRELATED_PROGRESS_MOVEMENT")
    return dict(missing_order=missing_order, wrong_order_digest=stale_order, private_extras=fake_extra,
                private_foreign_axis=fake_axis)


def verify():
    with TemporaryDirectory(prefix="private_", dir=ROOT) as name, audit_private(Path(name)) as _:
        root = Path(name)
        meta, raw, _ = work.baseline(require_pair=False)
        native, run = work.frozen_preflight()
        row = dict(scope=work.SCOPE, keys=work.KEYS, fixed_samples=work.SAMPLES,
                   materials=len(native["prepared_manifest"]), original_command=run,
                   baseline=meta["fiscal_transaction_files"], calendar=native["calendar"])
        old = historical_pair_and_rejections(root)
        review = mixed_stdout(root)
        boundaries = queue_and_formal_guards(root, raw)
        transaction = journal_recovery(root, raw)
        assert work.baseline(require_pair=False)[1] == raw
        return dict(status="PASS_PRIVATE_WAVE21_NATIVE_CANDIDATE_CHECKS", at=A.now(), source_preflight=row,
                    predecessor_checks=old, mixed_stdout_regression=review, private_original_journal=transaction,
                    queue_and_formal_guards=boundaries,
                    official_writes=False, production_lock_opened=False, production_started=False, signed_order=False)


if __name__ == "__main__":
    assert __debug__
    if sys.argv[1:2] == ["crash"]:
        _, _, raw_path, raw_boundary = sys.argv
        journal_crash(Path(raw_path), raw_boundary)
    else:
        assert not sys.argv[1:]
        print(json.dumps(verify(), ensure_ascii=False, indent=2))
