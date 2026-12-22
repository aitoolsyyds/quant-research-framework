"""Use two real fixture parents to verify pair waiting and private release."""
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pair

R = pair.R


def parent(root, name, fd):
    stat = os.fstat(fd)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    role = root / name
    pair.write(role / "INHERITED.json", {"pid": os.getpid(), "ppid": os.getppid(), "inode": [stat.st_dev, stat.st_ino]})
    other = root / ("198252" if name == "188808" else "188808") / "INHERITED.json"
    deadline = time.monotonic() + 5
    while not other.is_file() and time.monotonic() < deadline:
        time.sleep(.025)
    R.need(other.is_file(), "BOTH_ORIGINAL_PARENT_PROXIES_MUST_RUN")
    if name == "188808":
        return 17
    # Keep the second parent live after the first real exit, then finish.
    deadline = time.monotonic() + 5
    first_wait = root / "188808/WAIT.json"
    while not first_wait.is_file() and time.monotonic() < deadline:
        time.sleep(.025)
    R.need(first_wait.is_file() and R.read(first_wait)["native_exit"] == 17, "FIRST_PARENT_FAILURE_MUST_BE_OBSERVED")
    pair.write(role / "FINISHED_AFTER_PEER_FAILURE.json", {"first_wait": R.pin(first_wait)})
    return 0


def test():
    root = Path(mkdtemp(prefix="private-pair-", dir=pair.HERE))
    lock = root / "fixture.lease"
    home = root / "RUN"
    home.mkdir()
    with lock.open("xb+") as lease:
        fd = lease.fileno()
        stat = os.fstat(fd)
        inode = [stat.st_dev, stat.st_ino]
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        cmds = {n: [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "parent", str(home), n, str(fd)]
                for n in ("188808", "198252")}
        waits = pair.supervise(home, fd, cmds)
        observed = {n: R.read(home / n / "WAIT.json") for n in cmds}
        inherited = {n: R.read(home / n / "INHERITED.json") for n in cmds}
        assert len({v["pid"] for v in inherited.values()}) == 2
        assert all(inherited[n]["inode"] == inode and observed[n]["pid"] == inherited[n]["pid"]
                   and observed[n]["source"] == "ACTUAL_PARENT_WAIT" for n in cmds)
        assert [observed[n]["native_exit"] for n in cmds] == [17, 0]
        assert pair.L11.stamp(observed["188808"]["at"]) < pair.L11.stamp(observed["198252"]["at"])
        assert R.read(home / "198252/FINISHED_AFTER_PEER_FAILURE.json")["first_wait"] == waits["188808"]
        both = pair.write(home / "PAIR_RESULT.json", {"private_fixture": True, "status": "LANE_FAILURE_PRESERVED",
            "lease": {"path": str(lock), "device": stat.st_dev, "inode": stat.st_ino},
            "lanes": {n: {"actual_parent_wait": waits[n]} for n in cmds}})
        try:
            pair.release(home, lock, both)
        except pair.L11.Pending as error:
            blocked = str(error)
        else:
            raise AssertionError("RELEASE_MUST_WAIT_FOR_PARENT_DESCRIPTOR_CLOSE")
    released = pair.release(home, lock, both)
    assert released == pair.release(home, lock, both)
    closed = R.read(Path(released["path"]))
    assert [closed["lease"]["device"], closed["lease"]["inode"]] == inode
    return {"status": "VERIFIED_TWO_REAL_PARENTS_ON_ONE_PRIVATE_FD", "fixture": str(root),
            "independently_waited": observed, "same_inherited_inode": inode,
            "second_parent_finished_after_first_nonzero": True, "release_blocked_while_held": blocked,
            "released_and_reread": released, "production_started": False, "production_lock_opened": False}


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "parent":
        raise SystemExit(parent(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4])))
    print(json.dumps(test(), ensure_ascii=False, indent=2))
