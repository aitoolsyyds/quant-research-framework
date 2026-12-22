"""Use exact original --resume-bucket through restored windows and public runtime startup."""
import fcntl
import json
import os
from pathlib import Path
import sys
import tempfile

import retry as R


class ProbeStop(RuntimeError):
    pass


def child(fixture, k, fd):
    stage = R.doc(fixture / "STAGING.json")
    handoff = R.doc(fixture / "WINDOW_HANDOFF.json")
    bucket_root = fixture / "buckets" / f"bucket_{k:02d}"
    report_path = fixture / "board" / f"bucket_{k:02d}"
    lease = R.doc(fixture / "LEASE.json")
    inherited = os.fstat(fd)
    R.need((inherited.st_dev, inherited.st_ino) == (lease["device"], lease["inode"])
           and os.getppid() == lease["pid"], "PRIVATE_EXACT_INHERITED_INODE_REQUIRED")
    row, = [item for item in handoff["rows"] if item["bucket"] == k]
    window = Path(next(f["new"]["path"] for f in row["files"] if f["name"] == "window.parquet"))
    guard, counts = R.open_audit(stage, bucket_root, report_path, window)
    sys.addaudithook(guard)
    worker = R.original_worker(stage, k, fixture / "buckets")
    exact_setup = worker.set_up
    reached = {}

    def probed_setup():
        plan, digest, original, all_buckets, metadata = exact_setup()
        true_api = original.b56.NativeAPI

        def stop_at_exact_runtime(origin, **kwargs):
            api = true_api(origin, **kwargs)
            reached["runtime_source_count"] = len(api.engine.sources)
            reached["native_api_constructed"] = True
            reached["cached_window_read"] = counts["cached_window_opened"]
            reached["runtime_libraries_from_original_A62"] = [
                item for item in api.engine.public.reads if item["path"].endswith(".dylib")]
            raise ProbeStop("PRIVATE_PROBE_STOP_AFTER_ORIGINAL_CK_LOAD_ORACLES_AND_RUNTIME_CTOR")
        original.b56.NativeAPI = stop_at_exact_runtime
        return plan, digest, original, all_buckets, metadata

    worker.set_up = probed_setup
    sys.argv = [str(R.ENTRY), "--resume-bucket", str(k)]
    original_worker = worker.main()
    checkpoint = bucket_root / "checkpoint_recovery"
    cached = R.doc(checkpoint / "cache_receipt.json")
    started = R.doc(checkpoint / "started.json")
    failure = R.doc(bucket_root / "checkpoint_recovery_failure.json")
    ref = R.pin(checkpoint / "phase0_oracles.json")
    old_ref = next(f["old"] for f in row["files"] if f["name"] == "phase0_oracles.json")
    lane = next(spec["lane"] for spec in stage["frozen_bucket_rows"] if spec["bucket"] == k)
    R.need(original_worker == 2 and reached["native_api_constructed"] is True
           and reached["runtime_source_count"] == 265
           and "PRIVATE_PROBE_STOP_AFTER_ORIGINAL_CK_LOAD_ORACLES_AND_RUNTIME_CTOR" in failure["error"]
           and started["release"] == failure["authority"] == R.OLD_ORDER_SHA and started["resume"] is True
           and cached == {"mode": "OWN_WINDOW_ONLY", "body_opens": 0, "bytes": 0}
           and (counts["cached_window_open_count"], counts["copied_oracle_open_count"]) == (1, 1)
           and counts["D74_body_opens"] == counts["raw_vendor_body_opens"] == 0
           and not counts["denied_input_attempts"] and counts["cached_window_opened"] == str(window)
           and R.file_matches(ref, old_ref)
           and (fixture / "buckets" / f"lane_{lane}.lock").is_file()
           and not (bucket_root / "bucket_commit.json").exists(), "EXACT_PRIVATE_ORIGINAL_RESUME_BOUNDARY_FAILED")
    R.write(report_path / "PRIVATE_BODY_OPEN_AUDIT.json", {"bucket": k, "private_probe": True, **counts, **reached,
             "original_returned": original_worker, "lane_lock": str(fixture / "buckets" / f"lane_{lane}.lock"),
             "original_recovery_phase0_oracle": ref, "original_recovery_cache": cached,
             "inherited_private_inode": {"device": inherited.st_dev, "inode": inherited.st_ino}})


def main():
    folder = Path(tempfile.mkdtemp(prefix="private-costless-resume-", dir=R.HERE))
    (folder / "board").mkdir()
    initialized = R.template()
    R.write(folder / "STAGING.json", initialized)
    copied = R.copy_windows(initialized["original"], folder / "buckets")
    R.write(folder / "WINDOW_HANDOFF.json", copied)
    with (folder / "private.lock").open("x+b") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = os.fstat(handle.fileno())
        R.write(folder / "LEASE.json", {"device": state.st_dev, "inode": state.st_ino, "pid": os.getpid()})
        waits = R.old.child_waits(folder / "board",
                 lambda k: [sys.executable, "-B", str(Path(__file__).resolve()), "probe", str(folder), str(k), str(handle.fileno())],
                 R.write, lease_fd=handle.fileno())
    R.need([waits[k]["native_exit"] for k in R.C.FRESH] == [0, 0], f"PRIVATE_BOTH_ORIGINAL_BRANCHES_FAILED:{folder}")
    reports = {str(k): R.pin(folder / "board" / f"bucket_{k:02d}" / "PRIVATE_BODY_OPEN_AUDIT.json") for k in R.C.FRESH}
    return {"status": "PRIVATE_ORIGINAL_C98_RESUME_A_BOUNDARY_PASSED_28_31", "fixture": str(folder),
            "window_handoff": R.pin(folder / "WINDOW_HANDOFF.json"), "actual_private_waits": waits,
            "private_body_audits": reports, "production_started": False, "production_lock_opened": False}


if __name__ == "__main__":
    if sys.argv[1:2] == ["probe"]:
        child(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    else:
        print(json.dumps(main(), ensure_ascii=False, indent=2))
