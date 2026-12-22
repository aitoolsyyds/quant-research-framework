"""Seal a successful real bundle-3 restore and independently rehash its files."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

from restore_bundle import ARCHIVE_SHA, BUNDLE, EXPANDED, HERE, JOBS, SCOPES, need, original, pinned, preflight

PREVIOUS_COLD = EXPANDED / "cross_root_restore_candidate/FINAL_READBACK.json"
PREVIOUS_COLD_SHA = "1ac9602de46fd3a6021c38e43a8a18b642ab983dbcc09cb6d9716fd57699b962"
V1 = HERE.parent / "versioned_entry_candidate"
PARENT_ACCEPTANCE = V1 / "controller_verification_001/CONTROLLER_VERSION_V1_ACCEPTANCE.json"
PARENT_ACCEPTANCE_SHA = "eeb611e82cf548a5cd6200764da1a55009f2b94bca545317a81c2e7bef90610d"


def pin(path):
    return original.pin(path)


def document(path):
    return json.loads(path.read_bytes())


def json_eq(ref):
    return original.exact(ref)


def seal(run, output):
    need(output.parent == HERE and output.name in {"FINAL_READBACK.json", "FINAL_READBACK_RECHECK.json"}
         and output.resolve() == output and run.parent == HERE and run.name.startswith("supervised-bundle-3-"),
         "BUNDLE3_EXACT_PRIVATE_EVIDENCE")
    pinned(PREVIOUS_COLD, PREVIOUS_COLD_SHA)
    pinned(PARENT_ACCEPTANCE, PARENT_ACCEPTANCE_SHA)

    launch_ref, wait_ref, stdout_ref = [pin(run / name) for name in ("LAUNCH.json", "WAIT.json", "STDOUT.json")]
    launch, wait, result = [json_eq(ref) for ref in (launch_ref, wait_ref, stdout_ref)]
    dest = JOBS / run.name
    root = dest / "content"
    root_stat = root.stat()
    need(launch["pid"] == wait["pid"] and launch["parent"] == wait["parent"]
         and wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["actual_exit"] == 0 and wait["reason"] is None
         and wait["observed_group_peak"] <= launch["group_rss_limit"]
         and launch["output"] == str(dest)
         and launch["argv"][2:] == [str(HERE / "restore_bundle.py"), BUNDLE, str(dest), "--expect-sha256", ARCHIVE_SHA],
         "BUNDLE3_ACTUAL_ORIGINAL_WORKER_TERMINAL")
    complete_ref = pin(dest / "COMPLETE.json")
    binding = json_eq(result["binding"])
    need(result == json_eq(complete_ref) and result["status"] == "C140_PRIVATE_RESTORED_FROM_EXPANDED_ARCHIVE"
         and result["bundle"] == BUNDLE and result["same_device_as_archive"] is True and result["content_root"] == str(root)
         and result["physical_root_device_inode"] == [root_stat.st_dev, root_stat.st_ino],
         "BUNDLE3_NATIVE_COMPLETION_AND_PHYSICAL_ROOT")
    source, archive, measure, manifest, approvals = preflight(BUNDLE, None, ARCHIVE_SHA)
    need(pin(source) == archive == binding["archive"] and binding["private_content"] == str(root)
         and binding["logical_roots"] == [x["original_root"] for x in manifest["scopes"]]
         and binding["expected_device"] == root_stat.st_dev,
         "BUNDLE3_PROTECTED_SOURCE_FRAME_AND_BINDING")
    selection_path = EXPANDED / "SELECTION.json"
    selection = json.loads(pinned(selection_path, original.VETTED[selection_path]))
    approved_scopes = [next(r for r in selection["scopes"] if r["label"] == label) for label in SCOPES]
    cold_path = original.PACK / "cold_restore_candidate/cold_restore.py"
    raw = pinned(cold_path, original.VETTED[cold_path])
    cold = ModuleType("_bundle3_pinned_recovery_tree_checks")
    cold.__file__ = str(cold_path)
    exec(compile(raw, str(cold_path), "exec"), vars(cold))
    mapping = cold.validate_mapping(manifest, {"scopes": manifest["scopes"],
                                             "source": {"files": len(manifest["members"])}}, root)
    reread, pending = cold.validate_tree(manifest, root, complete=True)
    states = result["c140_actual"]["in_memory_path_translation_using_original_reader"]
    need(result["c140_actual"]["immutable_disk_manifests"] is True
         and result["c140_actual"]["original_absolute_path_rejection"] == "COMPACT_MEMBER_PATH"
         and len(mapping) == len(reread) == result["sha_verified_files_before_after_c140"] == 560
         and len(states) == 2 and result["keys"] == measure["keys"] == 86_268 and not pending,
         "BUNDLE3_FULL_RESTORED_ORIGINAL_C140_PROOF")
    predecessor = []
    original_members = 0
    for selected in approved_scopes:
        c140, = (x for x in states if (x["year"], x["native"]) == (selected["year"], selected["native"]))
        need(c140["keys"] == selected["keys"] and c140["states"] == selected["states"]
             and c140["canonical_per_block_checks"] == selected["blocks"], "BUNDLE3_ACTUAL_YEAR_C140")
        a = selected["a"][-1]
        b = selected["b"]
        a_persisted = json_eq(a["receipt"])
        b_persisted = json_eq(b["receipt"])
        ready = selected["members"][selected["label"] + "/READY.json"]
        ready = {k: ready[k] for k in ("path", "bytes", "sha256")}
        need(a["ready"] == a_persisted["result"]["ready"] == b_persisted["ready"] == ready
             and a_persisted["result"]["complete"] is True and a_persisted["result"]["keys"] == selected["keys"]
             and b_persisted["counts"]["numeric"] == dict(mode="prespecified_sample", checked=b["samples"],
                                                        expected=b["samples"], differences=0)
             and b_persisted["counts"]["structure"]["checked"] == selected["keys"],
             "BUNDLE3_PRIOR_A_B_SAME_READY")
        predecessor.append(dict(scope=selected["label"], records_A=selected["a"], record_B=b, ready=ready))
        for ref in selected["members"].values():
            physical = mapping[Path(ref["path"])].stat()
            prior_info = Path(ref["path"]).stat()
            need([prior_info.st_dev, prior_info.st_ino, prior_info.st_size, prior_info.st_mtime_ns,
                  prior_info.st_blocks] == ref["stamp"] and physical.st_dev == prior_info.st_dev
                 and physical.st_ino != prior_info.st_ino, "BUNDLE3_ORIGINAL_OWNERSHIP_OR_ALIAS")
            original_members += 1
    need(original_members == len(reread), "BUNDLE3_STAMP_ALL_OWNERS")
    manifest_sha = sha256(json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    extended = dict(
        status="C140_PRIVATE_CROSS_ROOT_ACTUAL_READBACK_SEALED", extension_for=BUNDLE,
        prior_cold_seal=pin(PREVIOUS_COLD), parent_v1_controller_acceptance=pin(PARENT_ACCEPTANCE),
        archive_authors=approvals, archive_original_AB=predecessor,
        bundles=[dict(bundle=BUNDLE, launch=launch_ref, wait=wait_ref, complete=complete_ref,
                      archive=archive, logical_roots=binding["logical_roots"], content_root=str(root),
                      files_rehashed=len(reread), keys=result["keys"], actual_c140_states=states,
                      physical_root=result["physical_root_device_inode"],
                      elapsed_seconds_one_run=result["elapsed_seconds"],
                      observed_group_peak_bytes=wait["observed_group_peak"], archive_manifest_sha256=manifest_sha)],
        all_original_result_members_stat_unchanged=original_members, same_project_volume_only=True,
        market_body_reads=0, production_lock_opened=False, production_applied=False, formal_credit_delta=0,
    )
    with output.open("x") as file:
        json.dump(extended, file, ensure_ascii=False, indent=2)
        file.write("\n")
    need(document(output) == extended, "BUNDLE3_EXTENSION_SEAL_READBACK")
    print(json.dumps(pin(output), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    seal(Path(sys.argv[1]).absolute(), Path(sys.argv[2]).absolute())
