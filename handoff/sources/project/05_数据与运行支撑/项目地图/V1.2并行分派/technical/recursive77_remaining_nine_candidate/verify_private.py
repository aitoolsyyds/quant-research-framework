"""Read all nine exact original lane projections and exercise private supervision."""
from datetime import timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import inventory
import managed
import priority
import review


def reject(fn, text):
    try:
        fn()
    except (AssertionError, ValueError) as issue:
        assert text in str(issue), issue
        return str(issue)
    raise AssertionError(text)


def verify_plans():
    _, _, old, rows = inventory.census()
    scope_key = old["references"]["c100_entry"]
    calendar = Path(json.loads(inventory.raw_pin(Path(old["references"]["c96_scope_and_readplan"]["path"]),
                         old["references"]["c96_scope_and_readplan"]["sha256"])[1])["date_axis"]["calendar_pin"]["path"])
    used = []
    def no_data(event, args):
        if event.startswith("socket.") or event in ("fcntl.flock", "fcntl.lockf"):
            raise ValueError("PRIVATE_PLAN_DISALLOWS_OPEN_OR_EXTERNAL")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(inventory.PROJECT):
                assert path == calendar or path.suffix in {".json", ".py", ".pyc", ".log", ".jsonl"}, "PRIVATE_PLAN_MUST_NOT_OPEN_DATA_BODY"
                assert not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC)
    sys.addaudithook(no_data)
    for batch, targets in inventory.BATCHES.items():
        lane_set = set()
        runner = managed.runtime(batch)
        for bucket in targets:
            input_row = rows[bucket]
            bare = runner.load_worker(scope_key)
            worker, lane = runner.narrow_worker(bare, bucket, runner.BUCKETS, "private-plan-only", [rows[t] for t in targets])
            selected, _, _, _, metadata = worker.set_up()
            assert lane == input_row["lane"] and selected["lanes"][lane] == [bucket] and not selected["lanes"][1-lane]
            assert metadata[bucket]["keys"] == input_row["keys"] and lane not in lane_set
            lane_set.add(lane)
            used.append({"batch": batch, "bucket": bucket, "lane": lane, "keys": metadata[bucket]["keys"],
                         "body_files": len(metadata[bucket]["authorized_parts_candidate"])})
    return used


def child_pair(base, runner, bad):
    base.mkdir()
    target = base / "private.lease"
    target.touch()
    with target.open("rb") as lease:
        fd = lease.fileno()
        observed = os.fstat(fd)
        program = "import os,sys,time; a=os.fstat(int(sys.argv[1])); assert a.st_ino==int(sys.argv[2]); time.sleep(.35); raise SystemExit(int(sys.argv[3]))"
        launch = lambda k: [sys.executable, "-I", "-B", "-c", program, str(fd), str(observed.st_ino), "7" if k == bad else "0"]
        def seal(path, doc):
            with path.open("x", encoding="utf-8") as stream:
                json.dump(doc, stream)
            return runner.pin(path)
        receipts = runner.child_waits(base, launch, seal, lease_fd=fd)
    assert list(receipts) == list(runner.custody.FRESH)
    assert all(v["source"] == "OWN_SUBPROCESS_WAIT" and v["native_exit"] == (7 if k == bad else 0)
               and v["pid"] == runner.doc(base/f"bucket_{k:02}/LAUNCH.json")["pid"] for k,v in receipts.items())
    return {str(k): v["native_exit"] for k,v in receipts.items()}


def private():
    names = list(inventory.BATCHES)
    paths = [(managed.runtime(x).ATTEMPT, managed.runtime(x).STAGE, managed.runtime(x).ORDER) for x in names]
    assert len({p for entry in paths for p in entry}) == 15
    group0, single = managed.runtime(names[0]), managed.runtime(names[-1])
    wrong_reader = reject(lambda: review.verify("batch-01", 37), "PRICE77_FRESH_REVIEW_EXACT_BUCKETS_ONLY")
    wrong_batch = reject(lambda: managed.runtime("batch-00"), "PRICE77_NINE_EXACT_DECLARED_BATCH_REQUIRED")
    pending_after_formal = reject(lambda: priority.future_formal({"final": {}}, {}),
                                  "WAIT_FOR_COORDINATOR_EXACT_CROSS26_WHOLE_AND_WAVE25_FORMAL_RECEIPT_PINS")
    moment = priority.clock(group0.stamp())
    datum = {"input": {"predecessor_old_pair": {"same_inode": "private", "same_inode_release": "private",
                                                 "closed_at": (moment-timedelta(minutes=1)).isoformat()}}, "entry": "private"}
    binding = group0.unsigned(datum, "private")
    approval = binding | {"issuer_chat": group0.OWNER, "status": "RELEASED_FOR_THIS_SCOPE", "start_at": (moment-timedelta(seconds=1)).isoformat(),
                          "end_at": (moment+timedelta(minutes=2)).isoformat()}
    group0.check_order(approval, datum, "private", moment.isoformat())
    wrong_lane = reject(lambda: group0.check_order(approval | {"buckets": [44, 15]}, datum, "private", moment.isoformat()),
                        "PRICE77_FRESH_ORDER_SCOPE_OR_OWNER_DRIFT")
    with TemporaryDirectory(dir=inventory.HERE, prefix="private-nine-") as sandbox:
        target = Path(sandbox)
        pair = child_pair(target / "pair", group0, 15)
        tail = child_pair(target / "last", single, None)
    cmd = [sys.executable,"-B",str(Path(__file__).resolve()),"plans-only"]
    plans = subprocess.run(cmd, capture_output=True, check=True, text=True, timeout=45)
    checked = json.loads(plans.stdout)
    assert len(checked) == 9
    return {"status": "PASS_NINE_ACTUAL_ORIGINAL_PLAN_PROJECTIONS_AND_PRIVATE_SUPERVISION", "original_plans": checked,
            "private_pair_exit": pair, "private_tail_exit": tail, "wrong_reader": wrong_reader, "wrong_batch": wrong_batch,
            "wrong_first_lane": wrong_lane, "future_formal_without_receipts": pending_after_formal,
            "prepared_bodies_opened": 0, "production_lock_opened": False, "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(verify_plans() if sys.argv[1:] == ["plans-only"] else private(), ensure_ascii=False, indent=2))
