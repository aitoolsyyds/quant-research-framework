"""Exercise retained parent and A/B guards with private products and real waits."""
from datetime import datetime, timedelta
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("_original_2011_candidate_test", HERE / "future.py")
lane = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lane)
R, original = lane.R, lane.original
ROLES = (("compute", "A-001"), ("check", "B-001"))


def isolated(root):
    plan = R.read(root / "PLAN.json")
    original.HERE, original.LOCK = root, root / "fixture.lease"
    original.expected_contract = lambda year: ({"supervisor": R.pin(original.SUPERVISOR), "max_minutes": 1}, plan)
    return plan


def fixture_worker(home, year, role, task):
    home = Path(home)
    plan = isolated(home.parent.parent)
    original.authorize_worker(home, role, task, year)
    if role == "check":
        original.validate_wait(home, "compute", "A-001", plan, expected_parent=os.getppid())
    original.read_guard(plan, home, role)
    out = Path(plan["old_output"])
    product = out / str(plan["native"])
    ready = out / "READY.json"
    mode = home.parent.parent.name

    def compute(native):
        if mode == "mutate":
            (product / "block_008/COMMIT.json").write_text("unexpected overwrite")
        for offset in plan["missing_offsets"]:
            folder = product / f"block_{offset:03}"
            folder.mkdir()
            original.write(folder / "COMMIT.json", {"native": native, "binding": plan["retained_binding"],
                                                     "keys": 1264, "dates": plan["frozen_days"][offset:offset + 4]})
            if mode == "fail":
                raise SystemExit(17)
        native_ready = original.write(product / "READY.json", {"native": native})
        original.write(ready, {"binding": plan["retained_binding"], "natives": [native_ready],
                               "keys": plan["frozen_observation_keys"]})
        return {"complete": True, "published": 2, "keys": plan["frozen_observation_keys"], "opens": []}

    def check(native, *, allow_empty):
        R.need(allow_empty, "EXACT_FROZEN_EMPTY_SAMPLE_SET")
        return {"native": native, "ready": R.pin(ready), "counts": {
            "structure": {"mode": "full", "expected": 3792, "checked": 3792, "differences": 0},
            "numeric": {"mode": "prespecified_sample", "expected": 0, "checked": 0, "differences": 0}}}

    result = (original.run_a(plan, SimpleNamespace(compute=compute)) if role == "compute"
              else original.run_b(plan, check))
    original.write(home / f"{task}.json", {"scope": plan["scope"], "role": role, "task": task, "pid": os.getpid(),
                                          "parent": os.getppid(), "result": result})


def prepare(root):
    root.mkdir()
    home = root / "attempt-001" / lane.JOB
    home.parent.mkdir()
    out = root / "product"
    retained = out / str(lane.NATIVE) / "block_008"
    retained.mkdir(parents=True)
    body = retained / "facts.parquet"
    body.write_bytes(b"synthetic retained fixture marker")
    commit = original.write(retained / "COMMIT.json", {"scope": lane.SCOPE, "private_fixture": True})
    control = original.write(root / "control.json", {"fixture_only": True})
    code = root / "fixture_operator.py"
    code.write_text("# private fixture only\n")
    st = code.stat()
    days = [f"2011-01-{i:02}" for i in range(3, 15)]
    plan = {"scope": lane.SCOPE, "native": lane.NATIVE, "old_output": str(out), "frozen_days": days,
            "frozen_observation_keys": 3792, "missing_offsets": [4, 0], "old_offsets": [8],
            "retained_binding": {"private_fixture": True},
            "old_commit_metadata": [commit], "old_body_identity_without_read": [R.stat_only(body, body.stat().st_size)],
            "a_b_source": {"annual": control, "entry": control, "adapter_and_control": []}, "date_catalogue": control,
            "frame": [control], "old_actual_a": [], "prepared_parts_prohibited": [],
            "calendar_metadata": control, "recovery": {"operator": R.pin(code), "source": R.pin(code),
                "registry": control, "old": str(code), "same_device_inode": [st.st_dev, st.st_ino]}}
    original.write(root / "PLAN.json", plan)
    (root / "future.py").write_text(f"import sys\nsys.path.insert(0, {str(HERE)!r})\n"
                                   "from verify_private import fixture_worker as worker\n")
    return home, commit, R.pin(body)


def refuse(callback, reason):
    try:
        callback()
    except ValueError as error:
        R.need(str(error) == reason, "UNEXPECTED_PRIVATE_ORDER_REJECTION:" + str(error))
        return str(error)
    raise AssertionError(reason)


def private_order(root):
    root.mkdir()
    lane.HERE = root
    lane.PAIR_JOB, lane.WAVE26 = root / "pair", root / "WAVE26.json"
    lane.PAIR_JOB.mkdir()
    board = root / "adoption"
    (board / "post-001").mkdir(parents=True)
    lane.PAIR_FINAL, lane.PAIR_FORMAL = board / "FINAL_READBACK.json", board / "FORMAL_POST.json"
    lane.contract = lambda year: ({"max_minutes": 50, "private_fixture": True}, {})
    wait_missing = refuse(lane.predecessor, "WAIT_FOR_DAILY01_MONTH31_FORMAL_READBACK_AFTER_FISCAL128")
    pair = ["other39-daily6.01.2024", "month61.31.2018"]
    counts = {"MONTH61_formal_axis_current": [662, 19069210], "OTHER39_daily6_formal_axis_current": [904, 53960706]}
    now = original.now()
    times = [(now - timedelta(seconds=i)).isoformat() for i in (5, 4, 3, 2, 1)]
    fiscal = original.write(lane.WAVE26, {"scope": "fiscal162.202006.202007", "status": "WAVE26_FISCAL128_READBACK"})
    native = original.write(lane.PAIR_JOB / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 0, "at": times[0]})
    result = original.write(lane.PAIR_JOB / "RESULT.json", {"private_fixture": True})
    post = original.write(board / "post-001/POST_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 0, "at": times[3]})
    original.LOCK = root / "authorized-fixture.lease"
    os.environ["CODEX_THREAD_ID"] = original.ISSUER
    with original.LOCK.open("xb+") as lease, (root / "other-fixture.lease").open("xb+") as other:
        stat = os.fstat(lease.fileno())
        release_path = lane.PAIR_JOB / "SAME_INODE_RELEASE.json"
        closed = {"path": str(original.LOCK), "device": stat.st_dev, "inode": stat.st_ino,
                  "parent_actual_wait": native, "pair_result": result, "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                  "acquired": True, "closed": True, "acquired_at": times[1], "closed_at": times[2]}

        def received(**overrides):
            release_path.write_text(json.dumps(closed | overrides))
            released = R.pin(release_path)
            lane.PAIR_FORMAL.write_text(json.dumps({"scope": pair, "counts": counts, "formal_write": True,
                "wave26_formal128": {"final": fiscal}, "parent_actual_wait": native, "same_inode_release": released}))
            lane.PAIR_FINAL.write_text(json.dumps({"scope": pair, "counts": counts, "status": "NATIVE_PAIR_FORMAL_READBACK_PASSED",
                "repeat_added": 0, "native_wait": native, "native_result": result, "post_wait": post,
                "formal_post": R.pin(lane.PAIR_FORMAL), "same_inode_release": released, "fiscal_final": fiscal,
                "key_total_this_pair": 96573, "sample_total_this_pair": 1536}))

        received(closed=False)
        refused_unclosed = refuse(lane.predecessor, "EXACT_FORMAL_PAIR_AND_SAME_INODE_PREDECESSOR_REQUIRED")
        received()
        order = root / "attempt-001/ORDER.json"
        order.parent.mkdir()
        payload = lane.order_contract("attempt-001") | {"start_at": times[4], "end_at": (now + timedelta(seconds=20)).isoformat()}
        order_ref = original.write(order, payload)
        assert lane.issued(order, order_ref["sha256"], lease.fileno()) == (
            datetime.fromisoformat(payload["start_at"]), datetime.fromisoformat(payload["end_at"]))
        wrong_inode = refuse(lambda: lane.issued(order, order_ref["sha256"], other.fileno()),
                             "INHERITED_FD_MUST_MATCH_PREDECESSOR_INODE")
        wrong_sha = refuse(lambda: lane.issued(order, "0" * 64, lease.fileno()), "EXACT_ISSUED_UNALTERED_ORDER")
    return {"prior_missing": wait_missing, "prior_unclosed": refused_unclosed, "fixture_order_accepted": True,
            "wrong_private_fd": wrong_inode, "wrong_order_digest": wrong_sha}


def verify():
    fixture = Path(mkdtemp(prefix="private-ab-", dir=HERE))
    observations = {}
    for mode, code in (("ok", 0), ("fail", 1), ("mutate", 1)):
        root = fixture / mode
        home, preserved_commit, preserved_body = prepare(root)
        lock = root / "fixture.lease"
        with lock.open("xb+") as lease, (root / "PARENT.log").open("xb") as log:
            fd = lease.fileno()
            st = os.fstat(fd)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            child = subprocess.Popen([sys.executable, "-I", "-B", str(Path(__file__).resolve()), "parent", str(root), str(fd)],
                                     pass_fds=(fd,), stdout=log, stderr=subprocess.STDOUT,
                                     env=os.environ | {"CODEX_THREAD_ID": original.ISSUER})
            R.need(child.wait(timeout=24) == code, f"UNEXPECTED_PRIVATE_ACTUAL_PARENT_EXIT:{mode}")
        with lock.open("rb") as lease:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            now = os.fstat(lease.fileno())
            R.need((st.st_dev, st.st_ino) == (now.st_dev, now.st_ino), "CHANGED_PRIVATE_LOCK_INODE")
        seen = {}
        for role, task in ROLES[:2 if code == 0 else 1]:
            path = home / "native" / task / f"{role}.exit.json"
            waited = R.read(path)
            R.need(waited["source"] == "OWN_SUBPROCESS_WAIT", "EXACT_PRIVATE_CHILD_WAIT")
            seen[role] = waited
        expected_a = 0 if mode == "ok" else 17 if mode == "fail" else 1
        R.need(seen["compute"]["native_exit"] == expected_a
               and (home / "native/B-001").exists() == (mode == "ok")
               and (home / "LANE_RESULT.json").exists() == (mode == "ok")
               and R.pin(Path(preserved_commit["path"])) == preserved_commit
               and R.pin(Path(preserved_body["path"])) == preserved_body, "OLD_BLOCKS_OR_FAILURE_ISOLATION_DRIFT")
        partial = original.read(root / "PLAN.json")["old_output"]
        product = Path(partial) / str(lane.NATIVE)
        extra = sorted(p.name for p in product.glob("block_*") if p.name != "block_008")
        R.need(extra == {"ok": ["block_000", "block_004"], "fail": ["block_004"], "mutate": []}[mode],
               "PRIVATE_INTERRUPTED_PARTIAL_COMMIT_NOT_RETAINED")
        observations[mode] = {"actual_parent_pid": child.pid, "actual_parent_exit": child.returncode,
                              "actual_children": seen, "prior_commit_and_body_preserved": True,
                              "new_blocks": extra, "native_B_started": mode == "ok",
                              "same_private_inode_reacquired": [st.st_dev, st.st_ino],
                              "parent_log": R.pin(root / "PARENT.log")}
    return {"status": "PRIVATE_TRUE_SUPERVISOR_AND_CHILDREN_VERIFIED", "fixture": str(fixture),
            "observed": observations, "order": private_order(fixture / "order"),
            "production_lock_opened": False, "production_started": False,
            "actual_market_body_reads": 0, "formal_credit": 0}


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "parent":
        root = Path(sys.argv[2])
        isolated(root)
        with os.fdopen(int(sys.argv[3]), "rb") as inherited:
            start = original.now()
            original.supervise_lane(root / "attempt-001" / lane.JOB, lane.YEAR, inherited, start, start + timedelta(seconds=20))
    else:
        print(json.dumps(verify(), ensure_ascii=False, indent=2))
