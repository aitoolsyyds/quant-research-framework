"""Verify actual bodies from both runs and the closed mixed-B receipt."""
import ast
import difflib
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import audit as frozen

frozen.HERE = HERE
frozen.CAP = 1 << 30


def main():
    label, = sys.argv[1:]
    check = HERE / label
    frozen.need(check.parent == HERE and frozen.read(HERE / f"{label}.exit").strip() == b"0",
                "PRIVATE_FULL_B_EXIT_ZERO_REQUIRED")
    sys.addaudithook(frozen.audit)
    result_path = check / "MIXED_B_COMPARISON.json"
    result = frozen.doc(result_path)
    frozen.need(result["status"] == "PASS_PRIVATE_MIXED_SOURCE_FULL_B_COMPARISON_CANDIDATE_ONLY",
                "CANDIDATE_FULL_B_PASS_REQUIRED")
    latest = frozen.checked(result["private_compute_output"])
    case, = [row for row in frozen.doc(frozen.WAVE / "checkpoint_review/CHECKPOINT_READBACK.json")["checkpoint_cases"]
             if row["scope"] == frozen.SID]
    old_refs = [case[k] for k in ("scope_ref", "plan", "compute_binding", "native_attempt_stamp")]
    old_refs += [*case["parts"].values(), *case["wire_verified_files"]]
    frozen.ALLOW_BODY.update(Path(p["path"]) for p in case["wire_verified_files"])
    for ref in old_refs:
        frozen.read(ref["path"], ref)
    found = {}
    for ref in latest["new_commits"]:
        current = frozen.checked(ref)
        tag = current["part"]
        first = frozen.doc(HERE / "compute-002/new_output/baseline" / tag / "commit.json")
        p = {**current["files"], **{Path(c["path"]).stem: c for c in current["coordinate_pins"]}}
        q = {**first["files"], **{Path(c["path"]).stem: c for c in first["coordinate_pins"]}}
        frozen.need(p.keys() == q.keys(), "REPLAY_BODY_MEMBER_SET")
        for name in p:
            one, other = p[name], q[name]
            frozen.ALLOW_BODY.update((Path(one["path"]), Path(other["path"])))
            frozen.need(frozen.read(one["path"], one) == frozen.read(other["path"], other),
                        "ACTUAL_REPLAY_BODY_DIVERGENCE")
        frozen.need(current["plain_sha256"] == first["plain_sha256"] == result["custody_by_part"][tag]["plain_sha256"],
                    "REPLAY_CANONICAL_ROWS_CHANGED")
        found[tag] = {"keys": current["keys"], "equal_physical_parquet_bodies": len(p),
                      "canonical_rows_sha256": current["plain_sha256"], "states": current["states"]}
    launch_dir = Path(latest["candidate_dispatch"]["path"]).parent
    launch = frozen.doc(launch_dir / "STARTED.json")
    original_code = frozen.read(launch["original_launcher"]["path"], launch["original_launcher"]).decode()
    extracted, = [node for node in ast.parse(original_code).body
                  if isinstance(node, ast.FunctionDef) and node.name == "run_phase"]
    original = ast.get_source_segment(original_code, extracted) + "\n"
    change = frozen.read(latest["candidate_dispatch"]["path"], latest["candidate_dispatch"]).decode()
    diff = "".join(difflib.unified_diff(original.splitlines(keepends=True), change.splitlines(keepends=True),
                                        fromfile="a92_frozen_run_phase", tofile="private_missing_block_dispatch"))
    with (HERE / "A92_DISPATCH.diff").open("x") as out:
        out.write(diff)
    cmp = result["whole_year"]
    frozen.need(cmp["full_keys"] == 24644 and cmp["numerical_keys"] == 1464
                and not cmp["structural_differences"] and not cmp["independent_sample_differences"]
                and sum(p["keys"] for p in found.values()) == 2928 and len(old_refs) == 135,
                "FINAL_PARTITION_CLOSURE")
    frozen.record(HERE / "CANDIDATE_ACCEPTANCE_READBACK.json", {
        "status": "PRIVATE_CANDIDATE_STRUCTURAL_AND_FIXED_SAMPLE_CHECK_PASS_WAIT_MODERATOR",
        "scope": frozen.SID, "compute": result["private_compute_output"], "compute_exit": result["private_compute_exit"],
        "mixed_B_result": frozen.pin(result_path), "mixed_B_process_exit": frozen.pin(HERE / f"{label}.exit"),
        "source_dispatch_diff": frozen.pin(HERE / "A92_DISPATCH.diff"), "new_replay_bodies": found,
        "old_pins_rechecked_and_unchanged": len(old_refs), "all_structural_keys": cmp["full_keys"],
        "fixed_sample_keys": cmp["numerical_keys"], "new_blocks_fixed_sample_keys": result["sample_keys_in_new_parts"],
        "allocated_new_keys": 2928, "formal_credit_delta": 0, "official_b_receipt": False,
    })


if __name__ == "__main__":
    main()
