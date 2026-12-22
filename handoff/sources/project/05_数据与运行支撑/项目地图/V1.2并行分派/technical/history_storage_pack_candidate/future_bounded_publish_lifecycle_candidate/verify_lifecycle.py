"""Observe real subprocess waits, recovery, catalog queries and native cold readback."""

from hashlib import sha256
import json
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys

import lifecycle as life


def main(label):
    job = life.job_path(label)
    proof = life.HERE / "evidence" / label
    life.need(not job.exists() and not proof.exists(), "NEW_PRIVATE_JOB_AND_EVIDENCE_LABEL_REQUIRED")
    proof.parent.mkdir(parents=True, exist_ok=True)
    proof.mkdir()
    source = life.PACK / "frame_repack_expanded_candidate/expanded-run-qmcebjf1"
    original_frames = {path: life.pin(path) for path in (source / choice / "frame.zst"
                       for choice in ("bundle-1", "bundle-2", "bundle-3"))}
    records = {}

    def run(name, args, status, reason=None, *, interrupted=False):
        argv = [sys.executable, "-I", "-B", str(life.HERE / "lifecycle.py"), *args]
        out, err = proof / (name + ".stdout"), proof / (name + ".stderr")
        with out.open("xb") as out_fd, err.open("xb") as err_fd:
            child = subprocess.Popen(argv, stdout=out_fd, stderr=err_fd)
            actual = child.wait(timeout=180)
        life.need(actual == status and not err.read_bytes(), "UNEXPECTED_REAL_SUBPROCESS_WAIT:" + name + ":" +
                  str(actual) + ":" + out.read_text()[-1300:] + ":" + err.read_text()[-800:])
        row = {"argv": argv, "pid": child.pid, "actual_exit": actual, "stdout": life.pin(out), "stderr": life.pin(err)}
        records[name] = row
        life.write(proof / (name + ".wait.json"), life.wire(row))
        if interrupted:
            return row
        result = json.loads(out.read_bytes())
        life.need(reason is None or result["reason"] == reason, "WRONG_NEGATIVE_CASE:" + name)
        return result

    interrupted = run("01-kill-complete-staging", ["publish", label, "--crash-after-staging"], -signal.SIGKILL, interrupted=True)
    point = job / "ACTUAL_CRASH_POINT_COMPLETE_STAGING_BEFORE_CHECK.json"
    staged = json.loads(point.read_bytes())
    scratch = job / staged["scratch"]
    life.need(staged["pid"] == interrupted["pid"] and scratch.is_dir(), "PRIVATE_STAGING_RESIDUE_NOT_OBSERVED")
    run("02-lookup-staging", ["lookup", label], 75, "SCOPE_NOT_PUBLISHED")
    interrupted = run("03-kill-durable-object", ["publish", label, "--crash-after-seal"], -signal.SIGKILL, interrupted=True)
    point = job / "ACTUAL_CRASH_POINT_AFTER_DURABLE_OBJECT_BEFORE_CATALOG.json"
    sealed = json.loads(point.read_bytes())
    life.need(sealed["pid"] == interrupted["pid"] and not scratch.exists() and sealed["scope"] == life.LABEL,
              "STALE_PRIVATE_SCRATCH_NOT_CLEANED_ON_RETRY")
    run("04-lookup-unregistered-object", ["lookup", label], 75, "SCOPE_NOT_PUBLISHED")
    resumed = run("05-resume-catalog", ["publish", label], 0)
    life.need(resumed["status"] == "RECOVERED_AND_PUBLISHED", "MISSING_REAL_RECOVERY")
    db = job / "catalog.sqlite3"
    prior_db = life.pin(db)
    repeated = run("06-repeat-publish", ["publish", label], 0)
    life.need(repeated["status"] == "ALREADY_PUBLISHED" and life.pin(db) == prior_db
              and life.pin(Path(sealed["object_seal"]["path"])) == sealed["object_seal"], "REPEAT_CHANGED_PUBLISHED_OBJECT_OR_DB")
    found = run("07-lookup", ["lookup", label], 0)
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as dbh:
        rows = dbh.execute("SELECT scope, identity, seal_sha FROM archive_catalog").fetchall()
    life.need(rows == [(life.LABEL, life.B_SHA, sealed["object_seal"]["sha256"])]
              and found["status"] == "CATALOG_LOOKUP_PUBLISHED", "PERSISTENT_SQLITE_QUERY_MISMATCH")
    reopened = run("08-native-cold-read", ["read", label], 0)
    run("09-mix-batch", ["probe-mixed", label], 75, "FRAME_PACK_MEMBER_SET_CHANGED")
    run("10-other-scope", ["lookup", label, "2025-641950"], 75, "SCOPE_NOT_PUBLISHED")
    life.need(reopened["status"] == "REOPENED_CATALOG_AND_COLD_C140_PASSED"
              and life.pin(db) == prior_db and all(life.pin(p) == ref for p, ref in original_frames.items())
              and not list(job.glob("scratch-*")), "READ_FALLBACK_OR_PUBLICATION_DRIFT")
    frame = Path(found["frame"]["path"])
    object_use = life.allocation(frame.parent)
    job_use = life.allocation(job)
    maximum = max(staged["peak"], sealed["peak"], resumed["peak_checkpoint_allocated_bytes"],
                  reopened["peak_checkpoint_allocated_bytes"])
    report = {
        "status": "ACTUAL_PRIVATE_C140_LIFECYCLE_AND_INTERRUPTION_RECOVERY_PASSED",
        "scope": life.LABEL, "fixed_samples": life.SAMPLES, "structural_keys": life.KEYS, "native_blocks": life.BLOCKS,
        "old_frames_metadata_and_bytes_unmodified": list(original_frames.values()),
        "catalog_rows": rows, "checkpoints_publish": sealed["checkpoints"],
        "checkpoints_cold_read": reopened["checkpoints"], "actual_crash_waits": [-9, -9],
        "peak_observed_file_allocation_bytes": maximum, "archive_frame": found["frame"],
        "archive_frame_allocated_bytes": frame.stat().st_blocks * 512, "persisted_archive_object": object_use,
        "persisted_catalog_allocated_bytes": db.stat().st_blocks * 512, "persisted_whole_private_job": job_use,
        "persisted_frame_bytes_per_key": frame.stat().st_blocks * 512 / life.KEYS,
        "persisted_archive_plus_catalog_bytes_per_key": (object_use["allocated_bytes"] + db.stat().st_blocks * 512) / life.KEYS,
        "budget_bytes": life.BUDGET, "runs": records, "original_c140_cold_readback": reopened["native_readback"],
        "formal_credit": 0, "production_started": False, "production_lock_opened": False,
    }
    life.write(proof / "RESULT.json", life.wire(report))
    print(json.dumps({"status": report["status"], "result": str(proof / "RESULT.json"),
                      "peak": maximum, "persisted_bytes": job_use["allocated_bytes"],
                      "frame_bytes_per_key": report["persisted_frame_bytes_per_key"]}, ensure_ascii=False))


if __name__ == "__main__":
    life.need(len(sys.argv) == 2, "REQUIRE_NEW_PRIVATE_JOB_LABEL")
    main(sys.argv[1])
