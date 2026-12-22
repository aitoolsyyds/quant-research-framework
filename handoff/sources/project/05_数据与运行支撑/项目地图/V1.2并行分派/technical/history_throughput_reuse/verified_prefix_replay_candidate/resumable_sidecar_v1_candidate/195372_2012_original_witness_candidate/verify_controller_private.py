"""Actual short private child, exact path-bound slot, inherited inode and native release."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import controller as C


def rejected(reason, op):
    try:
        op()
    except ValueError as exc:
        assert str(exc) == reason, (str(exc), reason)
    else:
        raise AssertionError(reason)


def main():
    fixture = Path(mkdtemp(dir=HERE, prefix="private-single-controller-"))
    attempt = fixture / "attempt-001"
    attempt.mkdir()
    board = attempt / "controller_launch"
    lock = fixture / "private.lease"
    lock.touch()
    actual_lock = lock.stat()
    inode = {"path": str(lock), "device": actual_lock.st_dev, "inode": actual_lock.st_ino}
    owner, slot_path = attempt / "2012-195372", attempt / "SLOT.json"
    actor = "private-fixture-only"
    now = datetime.now(timezone.utc)
    floor = now - timedelta(seconds=10)
    fields = {"entry": C.pin(C.ENTRY), "native_lane": C.pin(HERE / "future.py"), "issuer": actor, "scope": C.SCOPE,
              "attempt": attempt.name, "predecessor": {"shared_inode": inode, "minimum_new_slot_start": floor.isoformat()}}
    wrong = C.publish(slot_path, fields | {"start_at": (floor - timedelta(seconds=1)).isoformat(),
                                          "end_at": (now + timedelta(minutes=2)).isoformat()})
    env = {"CODEX_THREAD_ID": actor}
    inner = ["import os,sys,pathlib; fd=int(sys.argv[1]); path=pathlib.Path(sys.argv[2]); "
             "ref=os.fstat(fd); assert ref.st_ino==path.stat().st_ino and ref.st_dev==path.stat().st_dev; "
             "print('PRIVATE_CHILD_VERIFIED_INHERITED_INODE_AND_STOPPED', flush=True); raise SystemExit(17)"]

    def invoke(mode, *args):
        assert mode == "native-child" and args[-2] == "--lease-fd"
        return [sys.executable, "-I", "-B", "-c", *inner, args[-1], str(lock)]

    with patch.multiple(C, HERE=HERE, ATTEMPT=attempt, BOARD=board, OWNER=owner, SLOT=slot_path, LOCK=lock, ISSUER=actor),             patch.object(C.P, "inode", return_value=inode), patch.object(C, "settings", return_value=fields),             patch.object(C, "command", side_effect=invoke), patch.dict(os.environ, env):
        rejected("195372_SLOT_MUST_FOLLOW_LATEST_WAVE27_FORMAL_AND_RELEASE", lambda: C.slot(wrong["sha256"], live=True))
        slot_path.rename(slot_path.with_name("OLD_WINDOW_REFUSAL.json"))
        signed = C.publish(slot_path, fields | {"start_at": floor.isoformat(),
                                               "end_at": (now + timedelta(minutes=2)).isoformat()})
        with patch.dict(os.environ, {"CODEX_THREAD_ID": "unauthorised-private-fixture"}):
            rejected("ONLY_ORIGINAL_CONTROLLER_CHAT_CAN_USE_PRODUCTION_MODE", lambda: C.slot(signed["sha256"], live=True))
        wrong_lock = fixture / "wrong.lease"
        wrong_lock.touch()
        with wrong_lock.open("rb") as fd:
            rejected("EXACT_INHERITED_195372_HEAVY_LEASE_REQUIRED", lambda: C.attach(signed["sha256"], fd.fileno()))
        assert not board.exists()
        with lock.open("rb") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            native, rc = C.attach(signed["sha256"], lease.fileno())
            assert rc == 17 and native["actual_exit"] == 17 and not owner.exists()
            assert (board / "native.stdout").read_text().strip() == "PRIVATE_CHILD_VERIFIED_INHERITED_INODE_AND_STOPPED"
        final, close_rc = C.close(signed["sha256"])
        assert close_rc == 17 and final == C.close(signed["sha256"])[0]
        wait, launched = C.read(board / "WAIT.json"), C.read(board / "LAUNCH.json")
        release = C.read(board / "SAME_INODE_RELEASE.json")
        assert wait["pid"] == launched["pid"] and launched["cwd"] == str(C.P.PROJECT)
        assert (release["device"], release["inode"]) == (inode["device"], inode["inode"])
        assert wait["native_exit"] == 17
        assert release["parent_actual_wait"] == C.pin(board / "WAIT.json") and release["closed"] is True
    result = C.publish(fixture / "VERIFICATION.json", {"status": "PASS_PRIVATE_195372_SINGLE_PARENT_WAIT_AND_SAME_INODE",
      "actual_launch": C.pin(board / "LAUNCH.json"), "actual_wait": C.pin(board / "WAIT.json"),
      "actual_same_inode_release": C.pin(board / "SAME_INODE_RELEASE.json"),
      "private_native_exit": rc, "B_was_not_started": True, "private_inode": inode, "identical_replay": True,
      "rejected_wrong_actor_wrong_fd_and_predecessor_window": True, "production_started": False,
      "production_lock_opened": False, "formal_credit": 0})
    print(result["path"])


if __name__ == "__main__":
    main()
