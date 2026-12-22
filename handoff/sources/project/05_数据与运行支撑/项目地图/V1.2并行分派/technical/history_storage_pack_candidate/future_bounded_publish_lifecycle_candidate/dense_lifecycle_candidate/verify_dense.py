"""Run one dense publication, a direct catalog query, and a new C140 cold read."""

from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sqlite3
import subprocess
import sys

import dense_lifecycle as dense

life = dense.base
PROFILE = "dense-36"
SPARSE = dense.HERE.parent / "evidence/actual-001/RESULT.json"
SPARSE_SHA = "ad3a3aca20466c278bb5e11c6a1c342f862d765948c3623715c7c2799308b8c8"
DENSITY_SHA = "2775efd3a4ac0e50f82b855058c2f0fe162bb7412d65563c57a6b0d12839c83d"
SOURCE_V1_SHA = "6734aeb32d064d70ad11260b0f6f9aa36290157c158c01799652ab23db5664bd"


def now():
    return datetime.now(timezone.utc).isoformat()


def main(label):
    evidence = dense.HERE / "evidence" / label
    job = life.job_path(label)
    life.need(not job.exists() and not evidence.exists(), "NEW_PRIVATE_DENSE_LABEL_REQUIRED")
    evidence.parent.mkdir(exist_ok=True)
    evidence.mkdir()
    frozen = json.loads(life.checked(life.PACK / "CONTROLLER_FROZEN_STORAGE_DENSITY_2140.json", DENSITY_SHA))
    capacity = json.loads(life.checked(life.PACK / "CONTROLLER_CAPACITY_READBACK_2128.json", life.CAPACITY_SHA))
    sparse = json.loads(life.checked(SPARSE, SPARSE_SHA))
    envelope = os.environ | {"C140_DENSE_BOUNDS": PROFILE, "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1",
                             "VECLIB_MAXIMUM_THREADS": "1", "MKL_NUM_THREADS": "1"}
    records = {}

    def run(name, arguments, status=0):
        argv = [sys.executable, "-I", "-B", str(dense.HERE / "dense_lifecycle.py"), *arguments]
        out, err = evidence / (name + ".stdout"), evidence / (name + ".stderr")
        start = now()
        with out.open("xb") as stdout, err.open("xb") as stderr:
            child = subprocess.Popen(argv, stdout=stdout, stderr=stderr, env=envelope)
            code = child.wait(timeout=180)
        record = {"pid": child.pid, "argv": argv, "started_at": start, "waited_at": now(),
                  "actual_exit": code, "stdout": life.pin(out), "stderr": life.pin(err)}
        records[name] = record
        life.write(evidence / (name + ".wait.json"), life.wire(record))
        life.need(code == status and not err.read_bytes(), "EXACT_REAL_SUBPROCESS_OUTCOME_REQUIRED:" + name + ":" +
                  out.read_text()[-1300:] + ":" + err.read_text()[-600:])
        return json.loads(out.read_bytes())

    new = run("01-publish", ["publish", label])
    life.need(new["status"] == "PUBLISHED" and new["scope"] == life.LABEL and new["budget_bytes"] == 36 << 20,
              "DENSE_PUBLICATION_REQUIRED")
    catalog = job / "catalog.sqlite3"
    catalog_before = life.pin(catalog)
    recorded = run("02-lookup", ["lookup", label])
    with sqlite3.connect(catalog.as_uri() + "?mode=ro", uri=True) as database:
        rows = database.execute("SELECT scope, identity, seal_sha FROM archive_catalog").fetchall()
    root = job / "objects" / life.LABEL
    seal = life.pin(root / "seal.json")
    life.need(recorded["status"] == "CATALOG_LOOKUP_PUBLISHED" and rows == [(life.LABEL, life.B_SHA, seal["sha256"])],
              "DENSE_ORIGINAL_B_PERSISTENT_CATALOG_LOOKUP_REQUIRED")
    cold = run("03-cold-original-c140", ["read", label])
    native = cold["native_readback"]["stdout"]
    life.need(cold["status"] == "REOPENED_CATALOG_AND_COLD_C140_PASSED" and cold["members"] == life.MEMBERS
              and native["namespace_qa"] == life.QA and native["ns2_profile"] == life.PROFILE
              and native["ns2_manifest_sha256"] == life.MANIFEST_SHA
              and native["ns2_role_audit_sha256"] == life.ROLE_AUDIT_SHA
              and native["checks"]["structure"] == {"mode": "full", "checked": 79000, "expected": 79000, "differences": 0}
              and native["checks"]["numeric"] == {"mode": "prespecified_sample", "checked": 8, "expected": 8, "differences": 0},
              "DENSE_ORIGINAL_C140_NS2_COLD_READBACK_REQUIRED")
    repeated = run("04-repeat-publish", ["publish", label])
    life.need(repeated["status"] == "ALREADY_PUBLISHED" and life.pin(catalog) == catalog_before
              and life.pin(root / "seal.json") == seal and not list(job.glob("scratch-*"))
              and life.pin(dense.BASE)["sha256"] == SOURCE_V1_SHA and life.pin(SPARSE)["sha256"] == SPARSE_SHA,
              "DENSE_COLD_READ_OR_REPEAT_MUTATED_ORIGINAL_PUBLICATION")
    obj = life.allocation(root)
    frame = root / "frame.zst"
    catalog_bytes = catalog.stat().st_blocks * 512
    persisted = obj["allocated_bytes"] + catalog_bytes
    sample_metrics = {
        "dense": {"scope": life.LABEL, "keys": life.KEYS, "archive_allocated_bytes": obj["allocated_bytes"],
                  "catalog_allocated_bytes": catalog_bytes, "total_same_scope_bytes": persisted,
                  "same_scope_bytes_per_key": persisted / life.KEYS, "frame_pin": life.pin(frame),
                  "frame_allocated_bytes": frame.stat().st_blocks * 512},
        "sparse": {"scope": sparse["scope"], "keys": sparse["structural_keys"],
                   "archive_allocated_bytes": sparse["persisted_archive_object"]["allocated_bytes"],
                   "catalog_allocated_bytes": sparse["persisted_catalog_allocated_bytes"],
                   "total_same_scope_bytes": sparse["persisted_archive_object"]["allocated_bytes"] + sparse["persisted_catalog_allocated_bytes"],
                   "same_scope_bytes_per_key": sparse["persisted_archive_plus_catalog_bytes_per_key"],
                   "frame_pin": sparse["archive_frame"], "frame_allocated_bytes": sparse["archive_frame_allocated_bytes"]},
    }
    go = {"status": "ACTUAL_DENSE_NS2_PRIVATE_C140_LIFECYCLE_PASSED", "recorded_at": now(), "profile": PROFILE,
          "catalog_rows": rows, "native_readback": cold["native_readback"], "sample_metrics": sample_metrics,
          "publication_peak_bytes": new["peak_checkpoint_allocated_bytes"], "publication_checkpoints": new["checkpoints"],
          "cold_read_peak_bytes": cold["peak_checkpoint_allocated_bytes"], "cold_checkpoints": cold["checkpoints"],
          "private_budget_bytes": new["budget_bytes"], "host_previous_budget_bytes_per_remaining_key": capacity["available_bytes_per_remaining_key_at_execution_floor"],
          "frozen_density_context": {key: frozen[key] for key in ("at", "middle_scope_share_pct",
              "middle_years_already_computed_scopes", "long_scope_share_of_remaining_keys_pct")},
          "injected_interruption_reused_evidence": life.pin(SPARSE), "actual_waits": records,
          "formal_credit": 0, "production_started": False, "production_lock_opened": False}
    life.write(evidence / "RESULT.json", life.wire(go))
    print(json.dumps({"status": go["status"], "scope": life.LABEL, "result": str(evidence / "RESULT.json"),
                      "dense": sample_metrics["dense"], "publish_peak_bytes": go["publication_peak_bytes"],
                      "cold_read_peak_bytes": go["cold_read_peak_bytes"]}, ensure_ascii=False))


if __name__ == "__main__":
    life.need(len(sys.argv) == 2, "REQUIRE_NEW_PRIVATE_DENSE_JOB_LABEL")
    main(sys.argv[1])
