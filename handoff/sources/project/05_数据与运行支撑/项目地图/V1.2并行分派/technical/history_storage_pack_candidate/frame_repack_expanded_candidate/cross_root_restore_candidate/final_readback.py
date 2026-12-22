"""Read back original custody, actual C140 waits, restored tree and duplicate refusal."""
import json
from pathlib import Path
import subprocess
import sys

from restore_bundle import EXPANDED, HERE, JOBS, load_compatible, need, pin, preflight


def load(path):
    return json.loads(path.read_bytes())


def finalize(runs):
    cold, _, _ = load_compatible()
    pinned = load(EXPANDED / "SELECTION.json")
    observed = []
    originals = set()
    for run in runs:
        run = run.resolve()
        need(run.parent == HERE and run.name.startswith("supervised-bundle-"), "EXACT_PRIVATE_SUPERVISOR_EVIDENCE")
        launch, wait, result = [load(run / filename) for filename in ("LAUNCH.json", "WAIT.json", "STDOUT.json")]
        need(launch["pid"] == wait["pid"] and launch["parent"] == wait["parent"] and wait["actual_exit"] == 0
             and wait["reason"] is None and wait["source"] == "OWN_SUBPROCESS_WAIT"
             and result["status"] == "C140_PRIVATE_RESTORED_FROM_EXPANDED_ARCHIVE"
             and wait["observed_group_peak"] <= launch["group_rss_limit"], "REQUIRE_ACTUAL_ORIGINAL_C140_PASS")
        job = Path(launch["output"])
        receipt = job / "COMPLETE.json"
        before = pin(receipt)
        need(job == JOBS / run.name and load(receipt) == result == load(run / "STDOUT.json"),
             "RESTORE_ACTUAL_NATIVE_RECEIPT_MISMATCH")
        sha = launch["argv"][-1]
        archive, ref, _, manifest, _ = preflight(result["bundle"], None, sha)
        need(pin(archive) == ref, "SEALED_ARCHIVE_REOPEN_SHA_MISMATCH")
        content = job / "content"
        mapping = cold.validate_mapping(manifest, {"scopes": manifest["scopes"], "source": {"files": len(manifest["members"])}}, content)
        reread, pending = cold.validate_tree(manifest, content, complete=True)
        states = result["c140_actual"]["in_memory_path_translation_using_original_reader"]
        need(result["c140_actual"]["original_absolute_path_rejection"] == "COMPACT_MEMBER_PATH"
             and len(mapping) == len(reread) == result["sha_verified_files_before_after_c140"] and not pending,
             "PHYSICAL_ROOT_READBACK_COVERAGE")
        for scope in manifest["scopes"]:
            selected, = (row for row in pinned["scopes"] if row["label"] == scope["label"])
            res, = (row for row in states if (row["year"], row["native"]) == (scope["year"], scope["native"]))
            need(res["states"] == selected["states"] and res["keys"] == selected["keys"]
                 and res["canonical_per_block_checks"] == selected["blocks"], "ORIGINAL_FROZEN_STATES_OR_BLOCK_ROSTER_DRIFT")
            for row in selected["members"].values():
                logical = Path(row["path"])
                old = logical.stat()
                physical = mapping[logical].stat()
                need([old.st_dev, old.st_ino, old.st_size, old.st_mtime_ns, old.st_blocks] == row["stamp"]
                     and (old.st_dev, old.st_ino) != (physical.st_dev, physical.st_ino),
                     "ORIGINAL_OWNER_STAT_DRIFT_OR_RESTORED_PHYSICAL_ALIAS")
                originals.add(str(logical))
        repeated = subprocess.run(launch["argv"], timeout=15, capture_output=True, text=True)
        need(repeated.returncode == 75 and json.loads(repeated.stdout) ==
             {"status": "RESTORE_REFUSED", "reason": "RESTORE_TARGET_ALREADY_EXISTS"}
             and not repeated.stderr and pin(receipt) == before, "EXISTING_NATIVE_COMPLETION_DID_NOT_PRESERVE")
        observed.append({"bundle": result["bundle"], "launch": pin(run / "LAUNCH.json"), "wait": pin(run / "WAIT.json"),
                         "complete": before, "archive": ref, "logical_roots": load(job / "BINDING.json")["logical_roots"],
                         "content_root": result["content_root"], "files_rehashed": len(reread), "keys": result["keys"],
                         "actual_c140_states": states, "physical_root": result["physical_root_device_inode"],
                         "elapsed_seconds_one_run": result["elapsed_seconds"],
                         "observed_group_peak_bytes": wait["observed_group_peak"],
                         "duplicate_actual_exit": repeated.returncode})
    failed = HERE / "native_restore_001"
    failed_wait = load(failed / "WAIT.json")
    need(failed_wait["actual_exit"] == 75 and not (JOBS / "sealed-bundle1-restore-001" / "COMPLETE.json").exists(),
         "FIRST_REFUSED_ATTEMPT_MUST_REMAIN_UNPUBLISHED")
    return {"status": "C140_PRIVATE_CROSS_ROOT_ACTUAL_READBACK_SEALED", "bundles": observed,
            "all_original_result_members_stat_unchanged": len(originals),
            "keys_read_back": sum(r["keys"] for r in observed),
            "blocks_read_back": sum(s["canonical_per_block_checks"] for r in observed for s in r["actual_c140_states"]),
            "readback_files": sum(r["files_rehashed"] for r in observed),
            "boundary_receipt": pin(HERE / "BOUNDARIES.json"),
            "readonly_candidate_code": [pin(p) for p in sorted(HERE.glob("*.py"))],
            "first_refusal": {"launch": pin(failed / "LAUNCH.json"), "wait": pin(failed / "WAIT.json"),
                              "stdout": pin(failed / "STDOUT.json")},
            "same_project_volume_only": True, "market_body_reads": 0, "production_lock_opened": False,
            "production_deployed": False, "formal_credit_delta": 0}


if __name__ == "__main__":
    need(1 <= len(sys.argv) - 1 <= 2, "RUN_ONE_OR_TWO_ACTUAL_EVIDENCE_DIRECTORIES")
    print(json.dumps(finalize([Path(s) for s in sys.argv[1:]]), ensure_ascii=False, indent=2))
