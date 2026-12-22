"""Generate every validation-month candidate with the existing score receiver and ranker."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
sys.path.insert(0, str(LANES / "selection"))
import selection


def run(output):
    old_policy = selection.read_json(selection.POLICY)
    pilot = selection.build_candidates()
    for receipt, envelope in pilot:
        key = f"{receipt['factor_id']}-{receipt['period_id']}.json"
        original = selection.read_json(selection.HERE / "moderator_score_reproduction" / key)
        selection.require(original == envelope, "PILOT_TARGET_REPRODUCTION_MISMATCH")
    contract = selection.read_json(selection.CONTRACT)
    first, last = contract["time_blocks"]["validation"]
    months = sorted({row["period_id"] for row in contract["schedule"] if first <= row["period_id"] <= last})
    plan = selection.read_json(HERE / "scan_plan.json")
    selection.require(old_policy["factors"] == plan["factors"] and len(months) == 48, "UNEXPECTED_FROZEN_PHASE")
    output.mkdir()
    policy = {**old_policy, "periods": months}
    selection.POLICY = output / "scan_policy.json"
    selection.dump(selection.POLICY, policy)
    scanned = selection.build_candidates()
    for old_receipt, old in pilot:
        newer, = [target for receipt, target in scanned if (receipt["factor_id"], receipt["period_id"])
                   == (old_receipt["factor_id"], old_receipt["period_id"])]
        expected, observed = [dict(msg["target"]) for msg in (old, newer)]
        # The destination policy file includes the new calendar list. Selection decisions do not change.
        for row in (expected, observed):
            row["bindings"] = {k: v for k, v in row["bindings"].items() if k != "selection_policy_sha256"}
        selection.require(expected == observed, "SCAN_POLICY_CHANGED_PILOT_DECISION")
    rows = [{"receipt": receipt, "envelope": target} for receipt, target in scanned]
    selection.dump(output / "targets.json", rows)
    summary = {"status": "PASS", "months": len(months), "batches": len(rows), "baseline_target_reproductions": len(pilot),
               "positions": sum(item["receipt"]["selected_count"] for item in rows),
               "canonical_score_comparisons": sum(item["receipt"]["canonical_score_comparisons"] for item in rows),
               "targets_sha256": sha256((output / "targets.json").read_bytes()).hexdigest()}
    selection.dump(output / "scan_receipt.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    selection.require(output.is_relative_to(HERE) and output != HERE, "OUTPUT_MUST_BE_IN_WAVE5")
    print(json.dumps(run(output)))
