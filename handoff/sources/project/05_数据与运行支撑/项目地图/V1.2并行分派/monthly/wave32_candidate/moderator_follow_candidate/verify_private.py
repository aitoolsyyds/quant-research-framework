"""Drive the whole follower protocol with private subprocesses and three tiny books."""

import contextlib
import fcntl
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import follow as protocol


def write(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body) + "\n", encoding="utf-8")
    return protocol.pin(path)


def fails(action, reason, expected=ValueError):
    try:
        action()
    except expected as error:
        assert reason in str(error), error
    else:
        raise AssertionError(f"No failure for {reason}")


def layout(root, fault):
    root.mkdir()
    (root / ".wave32-private").touch()
    lock = root / "v12-heavy.lock"
    lock.touch()
    identity = {"path": str(lock), "device": lock.stat().st_dev, "inode": lock.stat().st_ino}
    fiscal = root / "fiscal/FORMAL_ACCEPTANCE.json"
    fiscal_pin = write(fiscal, {"private": True})
    tech = root / "technical"
    release = tech / "SAME_INODE_RELEASE.json"
    technical = {"same_inode_release": write(release, identity), "technical_closed_at": protocol.now().isoformat(),
                 "fixture": True}
    supplement = tech / "SUPPLEMENT_RESULT.json"
    write(supplement, {"status": "PASS_BOTH_SUPPLEMENTS", "formal_credit_delta": 0,
                       "checks": [{"native": native, "exit": 0} for native in protocol.TECH_IDS],
                       "same_inode_release": technical["same_inode_release"]})
    technical["supplements"] = protocol.pin(supplement)
    control = root / "three-books"
    books = {name: write(control / name, body) for name, body in (
        ("验收记录.jsonl", {"slots": ["private-previous"]}),
        ("阶段进度百分比_当前.json", {"private": True}),
        ("自动财报162阶段验收索引_v1.json", {"private": True}),
    )}
    write(root / "fixture.json", dict(fault=fault, pair=protocol.PAIR, issuer=protocol.ISSUER,
          decision=protocol.DECISION, post=protocol.POST, counts=protocol.COUNTS, lock=identity, books=books,
          technical=technical, fiscal=fiscal_pin, **{"pass": protocol.PASS}))
    candidate = root / "candidate"
    for path in ("controller.py", "stage.py", "review.py", "admission/adopt.py"):
        location = candidate / path
        location.parent.mkdir(parents=True, exist_ok=True)
        location.write_bytes((protocol.HERE / "stub_driver.py").read_bytes())
    return dict(
        ROOT=root, PY=Path(sys.executable), CANDIDATE=candidate, SUPPLEMENT=supplement, TECH_RELEASE=release,
        REAL_LOCK=lock, FORMAL=fiscal, CONTROLLER=candidate / "controller.py", STAGER=candidate / "stage.py",
        REVIEW=candidate / "review.py", ADOPT=candidate / "admission/adopt.py",
        GRANT=candidate / "admission/grant.json", RUNS=candidate / "controller_runs",
        ACCEPTED=candidate / "accepted_native_pair", FORMAL_PAIR=candidate / "accepted_native_pair/FORMAL_POST.json",
    )


def actual_private_run(root, fault):
    surface = layout(root, fault)
    job, state = surface["RUNS"] / "fixture-job", root / "moderator"
    with (patch.multiple(protocol, **surface), patch("review.LANES", root),
          patch.dict(os.environ, {"CODEX_THREAD_ID": protocol.ISSUER}), contextlib.redirect_stdout(StringIO())):
        run = lambda: protocol.follow(job, state, 9, 0, 1)
        if fault in ("daily", "month"):
            fails(run, "ACTUAL_WAVE32_PARENT_FAILED_PRESERVE")
            actual = protocol.read(job / "WAIT.json")
            assert actual["native_exit"] == 1
            original = protocol.read(job / "RESULT.json")
            expected = {"daily": 9} if fault == "daily" else {"daily": 0, "month": 9}
            assert {role: row["native_exit"] for role, row in original["waits"].items()} == expected
            assert not (job / "SAME_INODE_RELEASE.json").exists() and not surface["GRANT"].exists()
            before = protocol.pin(job / "WAIT.json")
            fails(run, "ACTUAL_WAVE32_PARENT_FAILED_PRESERVE")
            assert before == protocol.pin(job / "WAIT.json")
            return {"actual_parent_exit": actual["native_exit"], "children": expected, "preserved_on_repeat": True}
        if fault == "post":
            fails(run, "WAVE32_ORIGINAL_FORMAL_POST_FAILED:8")
            assert protocol.read(state / "POST_WAIT.json")["native_exit"] == 8
            before = protocol.pin(state / "POST_LAUNCH.json")
            fails(run, "WAVE32_PREVIOUS_FORMAL_POST_FAILED_PRESERVE")
            assert before == protocol.pin(state / "POST_LAUNCH.json") and not surface["FORMAL_PAIR"].exists()
            return {"actual_post_exit": 8, "write_replay_prevented": True}
        try:
            result = run()
        except Exception:
            for artifact in (state / "dispatch.log", state / "DISPATCH_LAUNCH.json"):
                if artifact.is_file():
                    print(artifact.read_text(), file=sys.stderr)
            raise
        assert result["status"] == protocol.PASS
        reads = [state / "DISPATCH_LAUNCH.json", job / "JOINT_SLOT.json", job / "SAME_INODE_RELEASE.json",
                 state / "REVIEW_READY.json", state / "POST_LAUNCH.json", surface["FORMAL_PAIR"],
                 root / "three-books/验收记录.jsonl"]
        established = [protocol.pin(path) for path in reads]
        assert run() == result and established == [protocol.pin(path) for path in reads]
        with patch.object(protocol.os, "open", side_effect=AssertionError("existing release must not reopen")):
            lease = protocol.read(job / "LOCK_ACQUIRED.json")
            assert protocol.release_once(job, protocol.pin(job / "WAIT.json"), protocol.pin(job / "RESULT.json"),
                                         lease, lock=surface["REAL_LOCK"], budget=0) == established[2]
        book = root / "three-books/验收记录.jsonl"
        frozen = book.read_bytes()
        book.write_bytes(frozen.replace(b"private-previous", b"edited--previous", 1))
        fails(run, "FORMAL_EVENT_PREFIX_DRIFT")
        assert protocol.pin(state / "POST_LAUNCH.json") == established[4]
        return {"post_reused_read_only": True, "same_inode_receipt_reused": True,
                "actual_native_exits": [protocol.read(job / f"{role}.exit.json")["native_exit"] for role in ("daily", "month")],
                "formal_event_count": len(protocol.read(surface["FORMAL_PAIR"])["events"]),
                "old_book_prefix_drift_preserved": True}


def missing_predecessor(root):
    root.mkdir()
    holder = subprocess.Popen([sys.executable, "-I", "-B", "-c", "import time; time.sleep(10)",
                               "follow_supplement.py", "wait", "--dispatch-pid", "321"])
    try:
        with patch.multiple(protocol, SUPPLEMENT=root / "missing.json", TECH_RELEASE=root / "release.json",
                            FORMAL=root / "formal.json"):
            fails(lambda: protocol.wait_technical(holder.pid, 0, 1), "WAITING_FOR_TECHNICAL", protocol.Pending)
            holder.terminate()
            holder.wait()
            fails(lambda: protocol.wait_technical(holder.pid, 0, 1), "TECHNICAL_FOLLOWER_LOST")
    finally:
        if holder.poll() is None:
            holder.terminate()
            holder.wait()
    return {"live_without_publication_pending": True, "gone_without_publication_preserved": True}


def busy_private_lease(root):
    root.mkdir()
    lock = root / "fixture.lock"
    lock.touch()
    custody = {"lock": str(lock), "device": lock.stat().st_dev, "inode": lock.stat().st_ino}
    wait = write(root / "WAIT.json", {"at": protocol.now().isoformat()})
    result = write(root / "RESULT.json", {"fixture": True})
    with lock.open("rb") as other:
        fcntl.flock(other.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fails(lambda: protocol.release_once(root, wait, result, custody, lock=lock, budget=0),
              "WAITING_FOR_WAVE32_EXCLUSIVE_SAME_INODE_RELEASE", protocol.Pending)
    assert not (root / "SAME_INODE_RELEASE.json").exists()
    release = protocol.release_once(root, wait, result, custody, lock=lock, budget=0)
    assert protocol.read(release["path"])["closed"] is True
    return {"busy_pending": True, "real_private_reacquire_closed": True}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="moderator-private-", dir=protocol.HERE) as directory:
        root = Path(directory)
        evidence = dict(
            status="PASS_WAVE32_FOLLOWER_PRIVATE_CHAIN",
            predecessor=missing_predecessor(root / "predecessor"),
            busy_release=busy_private_lease(root / "busy"),
            success=actual_private_run(root / "success", None),
            daily_failure=actual_private_run(root / "day_failure", "daily"),
            monthly_failure=actual_private_run(root / "month_failure", "month"),
            post_failure=actual_private_run(root / "post_failure", "post"),
            production_dispatched=False, production_lock_opened=False, production_slot_signed=False,
            formal_production_books_written=False,
        )
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
