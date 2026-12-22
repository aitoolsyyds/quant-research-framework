"""Exercise actual journal crash/recovery against isolated copies, never the original writer lock."""
import fcntl
from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile

import adopt as A
import custody as C
import managed_collect as M

L = A.L
HOME = A.HERE


def private_files(root):
    C.need(root.resolve() == root and root.parent == HOME and root.name.startswith("private-"),
           "PRIVATE_FIXTURE_DIRECTORY_REQUIRED")
    return root / "books", root / "journal", root / "baseline"


def write_guard(root):
    def guard(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == C.LOCK:
                raise AssertionError("NO_PRODUCTION_LOCK_OPEN")
            if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                C.need(path.is_relative_to(root), "WRITE_OUTSIDE_PRIVATE_FIXTURE")
        if event in ("os.rename", "os.link", "os.symlink"):
            for name in args[:2]:
                C.need(Path(name).resolve().is_relative_to(root), "MUTATION_OUTSIDE_PRIVATE_FIXTURE")
        if event in ("os.remove", "os.rmdir", "os.mkdir"):
            C.need(Path(args[0]).resolve().is_relative_to(root), "MUTATION_OUTSIDE_PRIVATE_FIXTURE")
    sys.addaudithook(guard)


def immutable_inputs(root):
    evidence = root / "fixture_approval.json"
    ref = C.pin(evidence)
    data = C.read(ref)
    C.need(data["private_only"] is True, "FIXTURE_MUST_NOT_PASS_REAL_APPROVAL")
    baseline = C.read(C.pin(root / "baseline_sha.json"))
    return {"task": A.SCOPE, "evidence": ref, "root_document": data, "keys": A.KEYS,
            "states": C.STATES, "prespecified_cases": A.SAMPLES}, baseline


def child(root, mode):
    books, journal, cache = private_files(root)
    write_guard(root)
    rec, baseline = immutable_inputs(root)

    def crash_after_one_book(name):
        if name == L.PROGRESS:
            assert A.hashes(A.S.snapshot(books)["raw"])[L.PROGRESS] == baseline[L.PROGRESS]
            assert A.hashes(A.S.snapshot(books)["raw"])[L.EVENTS] != baseline[L.EVENTS]
            os._exit(73)

    args = {"before_replace": crash_after_one_book} if mode == "interrupt" else {}
    r = A.transact(books, journal, cache, rec, baseline, **args)
    print(json.dumps(r, ensure_ascii=False))


def seed(root, baseline):
    books, journal, cache = private_files(root)
    books.mkdir()
    for name, blob in baseline.items():
        (books / name).write_bytes(blob)
    (root / "fixture_approval.json").write_bytes(L.wire({"keys": A.KEYS, "states": C.STATES,
                      "private_only": True, "status": "FIXTURE_NO_PRODUCTION_APPROVAL"}))
    (root / "baseline_sha.json").write_bytes(L.wire(A.hashes(baseline)))
    return books, journal, cache


def actual_child(root, mode):
    launch = [str(C.NATIVE), "-B", str(Path(__file__).resolve()), "private-child", str(root), mode]
    started = L.now()
    with subprocess.Popen(launch, cwd=C.PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True, text=True) as process:
        identity = A.process_identity(process.pid)
        stdout, stderr = process.communicate(timeout=30)
    return {"at": L.now(), "started_at": started, "pid": process.pid, "identity": identity, "argv": launch,
            "actual_exit": process.returncode, "stdout": stdout, "stderr": stderr}


def rejects(fn, token):
    try:
        fn()
    except (ValueError, FileNotFoundError) as error:
        assert token in str(error), (token, str(error))
        return str(error).splitlines()[0]
    raise AssertionError(f"expected rejection {token}")


def private_collect(root):
    native = root / "toy_native.py"
    native.write_text(
        "import json, os, sys, time\n"
        "fd = int(sys.argv[1]); info = os.fstat(fd)\n"
        "print(json.dumps({'pid': os.getpid(), 'dev': info.st_dev, 'inode': info.st_ino}), flush=True)\n"
        "time.sleep(0.6)\n"
        "sys.exit(int(sys.argv[2]))\n", encoding="utf-8")
    proof = {}
    with (root / "private-lease.lock").open("x+b") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(lease.fileno())
        for exit_code in (0, 31):
            attempt = root / f"toy-{exit_code}"
            argv = [str(C.NATIVE), "-B", str(native), str(lease.fileno()), str(exit_code)]
            if exit_code:
                try:
                    M.phase(attempt, argv, lease.fileno())
                except AssertionError as error:
                    assert "native phase failed" in str(error)
                else:
                    raise AssertionError("EXISTING_SUPERVISOR_MUST_PROPAGATE_NATIVE_FAILURE")
            else:
                M.phase(attempt, argv, lease.fileno())
            board = attempt / "native" / M.TASK
            launch, stop = [C.read(C.pin(board / f"check.{state}.json")) for state in ("launch", "exit")]
            child = json.loads((board / "check.log").read_bytes())
            assert child["pid"] == launch["pid"] == stop["pid"] and launch["argv"] == argv
            assert (child["dev"], child["inode"]) == (info.st_dev, info.st_ino)
            assert stop["source"] == "OWN_SUBPROCESS_WAIT" and stop["native_exit"] == exit_code
            if not exit_code:
                C.true_native(launch, stop)
            proof[str(exit_code)] = {"launch": launch, "wait": stop, "actual_inherited_private_lock": child}
    return proof


def main():
    before = A.S.snapshot(A.CTL)["raw"]
    baseline = A.hashes(before)
    pre, qref, q, plans = C.archive()
    prefix = pre["retained_physical"]["jobs"]
    _, groups, files, offsets, keys, samples = C.check_segments(q, plans, prefix)
    assert (len(groups), len(files), len(offsets), keys, samples) == (12, 48, 24, 194506, 217)
    evidence = {
        "status": "PRIVATE_REHEARSAL_ONLY", "scope": C.SCOPE, "actual_existing_segments": len(groups),
        "actual_existing_segment_keys": keys, "actual_existing_segment_state_samples": samples,
        "actual_existing_segment_files": len(files), "production_scope_closed": False,
        "real_full_check_observed": False, "formal_credit": 0, "production_lock_opened": False,
    }
    with tempfile.TemporaryDirectory(prefix="private-", dir=HOME) as recovery_name, \
            tempfile.TemporaryDirectory(prefix="private-", dir=HOME) as foreign_name, \
            tempfile.TemporaryDirectory(prefix="private-", dir=HOME) as late_name:
        recovery, foreign, late = map(Path, (recovery_name, foreign_name, late_name))
        books, journal, _ = seed(recovery, before)
        recovery_failure = actual_child(recovery, "interrupt")
        assert recovery_failure["actual_exit"] == 73
        staged_ref = C.pin(journal / "active.json")
        mid = A.hashes(A.S.snapshot(books)["raw"])
        assert mid[L.EVENTS] != baseline[L.EVENTS] and mid[L.PROGRESS] == baseline[L.PROGRESS]
        assert mid[L.INDEX] == baseline[L.INDEX] and (journal / "staging").exists()

        foreign_books, foreign_journal, _ = seed(foreign, before)
        foreign_journal.mkdir()
        foreign_active = foreign_journal / "active.json"
        foreign_active.write_bytes(L.wire({"tasks": ["cross26.00.2011"], "before": baseline,
                                           "ctl": str(foreign_books)}))
        foreign_pin = C.pin(foreign_active)
        wrong_journal = actual_child(foreign, "resume")
        assert wrong_journal["actual_exit"] != 0 and "FOREIGN_OR_UNAPPROVED_ACTIVE_JOURNAL_PRESERVED" in wrong_journal["stderr"]
        assert C.pin(foreign_active) == foreign_pin and A.hashes(A.S.snapshot(foreign_books)["raw"]) == baseline

        late_books, late_journal, _ = seed(late, before)
        late_failed = actual_child(late, "interrupt")
        assert late_failed["actual_exit"] == 73
        progress = json.loads((late_books / L.PROGRESS).read_bytes())
        progress["PRIVATE_CONCURRENT_OUTSIDE_EDIT"] = True
        (late_books / L.PROGRESS).write_bytes(L.wire(progress))
        late_pins = A.hashes(A.S.snapshot(late_books)["raw"])
        retained_active = C.pin(late_journal / "active.json")
        late_resume = actual_child(late, "resume")
        assert late_resume["actual_exit"] != 0 and "OFFICIAL_EXPORT_RECOVERY_CONFLICT" in late_resume["stderr"]
        assert C.pin(late_journal / "active.json") == retained_active
        assert A.hashes(A.S.snapshot(late_books)["raw"]) == late_pins

        resumed = actual_child(recovery, "resume")
        assert resumed["actual_exit"] == 0, resumed["stderr"]
        added = json.loads(resumed["stdout"])
        assert added["added"] == [A.SCOPE] and added["recovered"] and not (journal / "active.json").exists()
        assert added["after"][L.INDEX] == baseline[L.INDEX]
        assert added["unique_event"]["keys"] == A.KEYS and added["unique_event"]["samples"] == A.SAMPLES
        replayed = actual_child(recovery, "resume")
        assert replayed["actual_exit"] == 0, replayed["stderr"]
        seen = json.loads(replayed["stdout"])
        assert seen["added"] == [] and not seen["recovered"] and seen["after"] == added["after"]
        assert all(x["identity"] is not None for x in
                   (recovery_failure, wrong_journal, late_failed, late_resume, resumed, replayed))

        old_home = C.HERE
        try:
            C.HERE = foreign
            tail = foreign / "TAIL_COMPLETIONS.json"
            wrong_year = {"scope": "cross26.00.2011", "queue": qref, "segments": []}
            tail.write_bytes(L.wire(wrong_year))
            old = rejects(lambda: C.build(C.pin(tail)), "REQUIRE_EXACT_FOUR_REAL_TAIL_GROUPS")
            bogus = {"scope": C.SCOPE, "queue": qref,
                     "segments": [{"segment": segment, "completion": r["completion"]}
                                  for segment, r in zip(C.PLANNED, prefix[:4], strict=True)]}
            tail.write_bytes(L.wire(bogus))
            reused = rejects(lambda: C.build(C.pin(tail)), "EXACT_SEPARATE_ORIGINAL_SEGMENT_OWNER")
            bogus["segments"].pop()
            tail.write_bytes(L.wire(bogus))
            missing = rejects(lambda: C.build(C.pin(tail)), "REQUIRE_EXACT_FOUR_REAL_TAIL_GROUPS")
            (foreign / "COLLECT_RUN.json").write_bytes(L.wire({"scope": C.SCOPE, "attempt": "collect-001",
                                                               "tail_completions": C.pin(tail)}))
            full_without_tail = rejects(lambda: C.review_native(C.pin(foreign / "COLLECT_RUN.json")),
                                        "REQUIRE_EXACT_FOUR_REAL_TAIL_GROUPS")
        finally:
            C.HERE = old_home
        private_c = private_collect(foreign)
        evidence.update(exact_private_recovery=dict(failure=recovery_failure, mid_transaction=mid,
                              original_journal=staged_ref, resumed=resumed, repeated=replayed,
                              original_fiscal_index_byte_identical=True),
                        foreign_active_preserved=wrong_journal, foreign_books_preserved=late_resume,
                        prior_or_incomplete_proof_rejected=[old, reused, missing, full_without_tail],
                        original_collect_supervisor_private_only=private_c)
    evidence["shared_book_hashes_unchanged_during_rehearsal"] = baseline == A.hashes(A.S.snapshot(A.CTL)["raw"])
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["private-child"]:
        child(Path(sys.argv[2]), sys.argv[3])
    else:
        assert not sys.argv[1:]
        main()
