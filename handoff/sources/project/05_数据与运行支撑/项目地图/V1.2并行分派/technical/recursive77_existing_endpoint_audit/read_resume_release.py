"""Independently re-acquire the old production lock after both real recoveries."""

import argparse
import fcntl
import json
import os
import time

from resume_pair import BOARD, LOCK, OWNER, pin, read, require, stamp, write


def successful_reviews():
    receipts = []
    for bucket, keys in ((5, 3745), (6, 3638)):
        directory = BOARD / f"bucket_{bucket:02d}"
        wait_path = directory / "WAIT.json"
        if not wait_path.is_file():
            return None
        wait = read(wait_path)
        require(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int and
                wait["native_exit"] == 0 and wait["launch"] == pin(directory / "LAUNCH.json"),
                "PRICE77_NATIVE_RECOVERY_FAILED_PRESERVE_ORIGINAL_ATTEMPT")
        review_path = directory / "INDEPENDENT_REVIEW.json"
        if not review_path.is_file():
            return None
        review = read(review_path)
        require(type(review["actual_exit"]) is int and review["actual_exit"] == 0 and
                review["result"]["bucket"] == bucket and review["result"]["keys"] == keys and
                review["native_wait"] == pin(wait_path), "PRICE77_INDEPENDENT_RECOVERY_REVIEW_REQUIRED")
        receipts.append({"bucket": bucket, "wait": pin(wait_path), "review": pin(review_path)})
    return receipts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    require(os.environ.get("CODEX_THREAD_ID") == OWNER and 0 <= args.wait_seconds <= 21600,
            "ORIGINAL_COORDINATOR_AND_BOUNDED_WAIT_REQUIRED")
    deadline = time.monotonic() + args.wait_seconds
    receipts = successful_reviews()
    while receipts is None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            print("WAITING_FOR_PRICE77_ACTUAL_RECOVERY_AND_REVIEW")
            return 75
        time.sleep(min(15, remaining))
        receipts = successful_reviews()
    lease_path = BOARD / "LEASE.json"
    lease = read(lease_path)
    expected = {"path": str(LOCK), "device": lease["predecessor"]["device"], "inode": lease["predecessor"]["inode"],
                "original_lease": pin(lease_path), "accepted_buckets": receipts,
                "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True}
    destination = BOARD / "SAME_INODE_RELEASE.json"
    if destination.is_file():
        result = read(destination)
        require(all(result[k] == v for k, v in expected.items()), "PRICE77_PREVIOUS_RELEASE_MISMATCH")
    else:
        with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
            stat = os.fstat(handle.fileno())
            require((stat.st_dev, stat.st_ino) == (expected["device"], expected["inode"]), "PRICE77_RELEASE_INODE_CHANGED")
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            require(successful_reviews() == receipts, "PRICE77_ORIGINAL_REVIEW_FILES_CHANGED")
            result = expected | {"acquired_at": stamp()}
        result["closed_at"] = stamp()
        write(destination, result)
    print(json.dumps(pin(destination)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
