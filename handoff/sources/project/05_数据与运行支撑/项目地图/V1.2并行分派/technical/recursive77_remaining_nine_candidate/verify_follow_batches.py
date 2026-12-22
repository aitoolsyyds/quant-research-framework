"""Rehearse the serial follower with real short subprocesses and a private inode."""
from pathlib import Path
from tempfile import TemporaryDirectory
import fcntl
import json
import os
import subprocess
import sys

from follow_batches import OriginalBatches, HERE, BATCHES, B_PASSED, UPSTREAM, Pending, Preserve, now, raw_pin, read


def save(path, obj):
    path.write_text(json.dumps(obj), encoding="utf-8")
    return raw_pin(path)[0]


def source(root, batch):
    index = list(BATCHES).index(batch)
    stage = root / "staged" / batch / "STAGING.json"
    ctrl = root / "attempts" / batch / "controller_launch"
    preceding = root / "attempts" / list(BATCHES)[index-1] / "controller_launch" / "SAME_INODE_RELEASE.json"
    return stage, stage.with_name("CONTROLLER_ORDER.json"), ctrl, preceding


def lock_ref(lock):
    st = lock.stat()
    return {"path": str(lock), "device": st.st_dev, "inode": st.st_ino}


def mark(path, text):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(text + "\n")


def fixture_parent(root, batch):
    stage, order, ctrl, _ = source(root, batch)
    sref, staged = read(stage)
    oref = raw_pin(order)[0]
    config = read(root / "fixture.json")[1]
    fail = config["failed_bucket"]
    lock = root / "private-native.lock"
    with lock.open("rb") as lease_fd:
        fcntl.flock(lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        save(ctrl / "LEASE.json", {"pid": os.getpid(), "stage": sref, "order": oref, "same_inode": lock_ref(lock)})
        for row in staged["input"]["buckets"]:
            k = row["bucket"]
            home = ctrl / f"bucket_{k:02d}"
            home.mkdir()
            with subprocess.Popen([sys.executable, "-B", "-c", "import sys; sys.exit(int(sys.argv[1]))",
                                   "31" if k == fail else "0"], cwd=root) as a:
                launch = save(home / "LAUNCH.json", {"scope": k, "source": "ACTUAL_CHILD_LAUNCH",
                                                    "pid": a.pid, "parent_pid": os.getpid()})
                actual = a.wait()
            wait = save(home / "WAIT.json", {"scope": k, "pid": a.pid, "source": "OWN_SUBPROCESS_WAIT",
                                           "native_exit": actual, "launch": launch})
            save(home / "BODY_OPEN_AUDIT.json", {"bucket": k, "expected_exit": actual, "raw_vendor_body_opens": 0,
                 "data_bodies": sorted(part["frozen_body_reference"]["path"] for part in row["d74"]["prepared_parts"])})
            if actual == 0:
                b = subprocess.run([sys.executable, "-B", "-c", "pass"], cwd=root, check=False)
                save(home / "INDEPENDENT_REVIEW.json", {"native_wait": wait, "actual_exit": b.returncode,
                     "result": {"bucket": k, "status": B_PASSED, "keys": row["keys"],
                                "independent_numeric_cases": row["target_natives"],
                                "independent_nonfinite_cases": row["target_natives"]}})
        return 2 if fail in BATCHES[batch] else 0


def fixture(root, batch, action, args):
    assert root.parent == HERE and root.name.startswith("private_follow_")
    stage, order, ctrl, preceding = source(root, batch)
    config = read(root / "fixture.json")[1]
    ids = list(BATCHES[batch])
    code = 0
    if action in ("preflight", "stage"):
        floor_release = raw_pin(root / "fiscal126_release.json")[0]
        previous = floor_release if batch == "batch-01" else raw_pin(preceding)[0]
        # This is alias-incompatible with every real source and is created only inside the temporary fixture.
        upstream = {key: {"fixture": key} for key in UPSTREAM}
        upstream["fiscal126"]["same_inode_release"] = floor_release
        core = {"buckets": [config["body"][str(k)] for k in ids], "predecessor_old_pair": upstream | {
            "same_inode": lock_ref(root / "private-native.lock"), "same_inode_release": previous}}
        out = {"input": core}
        if action == "preflight" and (root / "WAIT_MODE").exists():
            out, code = {"reason": "WAIT_FOR_FIXTURE_FISCAL126"}, 75
        elif action == "stage":
            stage.parent.mkdir(parents=True)
            out = save(stage, out)
    elif action == "verify-stage":
        staged, data = read(stage)
        assert args == [staged["sha256"]]
        prev = data["input"]["predecessor_old_pair"]
        out = {"stage": staged, "buckets": ids, "previous_real_release": prev["same_inode_release"],
               "same_inode": prev["same_inode"]}
    elif action in ("controller-preflight", "dispatch"):
        sref = raw_pin(stage)[0]
        oref, signed = read(order)
        assert args == [sref["sha256"], oref["sha256"]] and signed["stage"] == sref
        out = {"order": oref}
        if action == "dispatch":
            mark(root / "dispatches.log", batch)
            ctrl.mkdir(parents=True)
            child = subprocess.Popen([sys.executable, "-B", __file__, "fixture-parent", batch], cwd=root)
            code = child.wait()
            out = save(ctrl / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": code,
                                           "pid": child.pid, "at": now().isoformat()})
    else:
        scope = "PRICE77_FIXED_ENDPOINT_REMAINING_NINE_" + batch
        waits = []
        for k in ids:
            home = ctrl / f"bucket_{k:02d}"
            waits.append({"bucket": k, "keys": config["body"][str(k)]["keys"], "wait": raw_pin(home / "WAIT.json")[0],
                          "independent": raw_pin(home / "INDEPENDENT_REVIEW.json")[0]})
        lock = root / "private-native.lock"
        inode = lock_ref(lock)
        wait = raw_pin(ctrl / "WAIT.json")[0]
        if action == "terminal-readback":
            out = {"status": "PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL", "scope": scope, "stage": raw_pin(stage)[0],
                   "order": raw_pin(order)[0], "parent_wait": wait, "same_inode": inode,
                   "accepted": waits, "formal_written": False}
        elif action == "controller-release":
            with lock.open("rb") as fd:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                st = os.fstat(fd.fileno())
                assert (st.st_dev, st.st_ino) == (inode["device"], inode["inode"])
                acquired = now().isoformat()
            out = save(ctrl / "SAME_INODE_RELEASE.json", inode | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                "acquired": True, "closed": True, "native_parent_wait": wait, "accepted": waits,
                "acquired_at": acquired, "closed_at": now().isoformat()})
        else:
            raise ValueError(action)
    print(json.dumps(out))
    return code


def setup(root, inventory, fail=None):
    (root / "private-native.lock").touch()
    save(root / "fiscal126_release.json", {"private_fixture": "formal floor stand-in"})
    save(root / "fixture.json", {"body": {str(row["bucket"]): {
        "bucket": row["bucket"], "keys": row["keys"], "target_natives": row["target_natives"],
        "d74": {"prepared_parts": [{"frozen_body_reference": {"path": str(root / f"{row['bucket']}-{i}.private")}}
                                     for i, _ in enumerate(row["d74"]["prepared_parts"])]},
    } for row in inventory["nine"]}, "failed_bucket": fail})
    return OriginalBatches(root, Path(__file__).resolve(), root)


def run_private():
    inventory = read(HERE / "READ_ONLY_INVENTORY.json")[1]
    result = {"status": "PASS_FOLLOWER_PRIVATE_REAL_SUBPROCESS_REHEARSAL_ONLY"}
    with TemporaryDirectory(dir=HERE, prefix="private_follow_") as tmp:
        root = Path(tmp)
        driver = setup(root, inventory)
        waiting = root / "WAIT_MODE"
        waiting.touch()
        preview, code = driver.preview()
        assert code == 75 and preview["original"]["output"]["reason"] == "WAIT_FOR_FIXTURE_FISCAL126"
        assert not driver.board.exists()
        try:
            driver.follow(0)
        except Pending:
            assert not (root / "dispatches.log").exists()
        else:
            raise AssertionError("missing fiscal floor was actuated")
        waiting.unlink()
        class CutAfterDispatch(OriginalBatches):
            def finish_existing(self, batch, controls, receipts):
                assert (controls / "WAIT.json").is_file()
                raise Pending("private interruption after the actual original dispatch")

        try:
            CutAfterDispatch(root, driver.entry, root).follow(0)
        except Pending as error:
            assert "private interruption" in str(error)
            assert (root / "dispatches.log").read_text().splitlines() == ["batch-01"]
        else:
            raise AssertionError("the private interruption did not stop before collecting")
        first = driver.follow(0)
        assert first["keys"] == inventory["scope"]["keys"] == 33170 and not first["formal_written"]
        assert driver.follow(0) == first and (root / "dispatches.log").read_text().splitlines() == list(BATCHES)
        result["successful_batches"] = [{"batch": r["batch"], "buckets": [x["bucket"] for x in r["buckets"]]}
                                        for r in first["batches"]]
        result["successful_reentry_dispatches"] = 0
        result["interruption_after_native_dispatch"] = "RECOLLECTED_WITH_NO_REDISPATCH"
        bad = root / "attempts/batch-01/controller_launch/bucket_04/INDEPENDENT_REVIEW.json"
        bad.write_text("{}")
        try:
            driver.follow(0)
        except ValueError as error:
            assert "RECEIPT_DRIFT" in str(error)
        else:
            raise AssertionError("changed original B was accepted")
        result["drifted_B_on_reentry"] = "REJECTED"
        result.update({name: first[name] for name in ("keys", "natives", "prepared_body_reads", "fixed_numeric_or_state_checks")})
    with TemporaryDirectory(dir=HERE, prefix="private_follow_") as tmp:
        root = Path(tmp)
        driver = setup(root, inventory, fail=44)
        for _ in range(2):
            try:
                driver.follow(0)
            except Preserve:
                assert (root / "dispatches.log").read_text().splitlines() == ["batch-01", "batch-02"]
            else:
                raise AssertionError("failed actual job retried or did not stop the queue")
        ctrl = root / "attempts/batch-02/controller_launch"
        assert (read(ctrl / "WAIT.json")[1]["native_exit"], read(ctrl / "bucket_44/WAIT.json")[1]["native_exit"],
                read(ctrl / "bucket_21/WAIT.json")[1]["native_exit"]) == (2, 31, 0)
        assert not (ctrl / "SAME_INODE_RELEASE.json").exists() and not (root / "attempts/batch-03").exists()
        result["failed_batch"] = {"batch": "batch-02", "parent_exit": 2, "bucket_44_exit": 31, "bucket_21_exit": 0,
                                  "redispatches": 0, "following_batch_started": False}
    with TemporaryDirectory(dir=HERE, prefix="private_follow_") as tmp:
        root = Path(tmp)
        driver = setup(root, inventory)
        _, order, ctrl, _ = source(root, "batch-01")
        ctrl.mkdir(parents=True)
        try:
            driver.follow(0)
        except Pending as error:
            assert "WITHOUT_REAL_PARENT_WAIT" in str(error)
        else:
            raise AssertionError("attempt with absent wait got replaced")
        ctrl.rmdir()
        ctrl.parent.rmdir()
        order.parent.mkdir(parents=True)
        save(order, {"original_untouched": True})
        try:
            driver.follow(0)
        except Preserve as error:
            assert "SIGNED_ORDER_PRESERVED" in str(error) and read(order)[1]["original_untouched"]
        else:
            raise AssertionError("order got overwritten")
        assert not (root / "dispatches.log").exists()
        result["pending_or_preexisting_owner"] = "PRESERVED"
    result.update({"live_dispatches": 0, "production_lock_opened": False, "formal_written": False,
                   "private_inode": "real exclusive locks on isolated temporary file only"})
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run_private()
    elif sys.argv[1] == "fixture-parent":
        raise SystemExit(fixture_parent(Path.cwd(), sys.argv[2]))
    else:
        raise SystemExit(fixture(Path.cwd(), sys.argv[1], sys.argv[2], sys.argv[3:]))
