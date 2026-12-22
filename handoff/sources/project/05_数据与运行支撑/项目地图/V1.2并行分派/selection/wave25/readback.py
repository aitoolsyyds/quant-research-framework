"""Reopen the evidence and independently check the target and refusal boundaries."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SEL = HERE.parent
EXPECTED = {
    "MARA": ("SHARADAR:192581", "Mom12m", 1),
    "AMTX": ("SHARADAR:198722", "Mom12m", 6),
    "BRPA": ("SHARADAR:121393", "AssetGrowth", 8),
}


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def main():
    pinned = [HERE / "verification.json", *sorted((HERE / "original_card_wrappers").glob("*.json")),
              HERE / "isolated_state/feedback_receipts.sqlite3"]
    before = {str(p.relative_to(HERE)): digest(p) for p in pinned}
    proc = subprocess.run([sys.executable, "-B", str(HERE / "check_handoff.py")], cwd=ROOT,
                          text=True, capture_output=True, check=True)
    assert before == {str(p.relative_to(HERE)): digest(p) for p in pinned}
    result = json.loads((HERE / "verification.json").read_text())
    for source in result["source_pins"]:
        assert digest(Path(source["path"])) == source["sha256"]
    matched = {}
    for case in result["case_results"]:
        assert case["native_candidate_output"] == {"status": "REJECTED", "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"}
        assert case["analysis_target"] is case["order_target"] is case["actual_historical_project_intake_at"] is None
        assert case["price_and_session"]["historical_executable_offer_usd"] is None
        for score in case["score_observations"]:
            target = score["frozen_02_root_target_id_if_same_security_and_decision"]
            if not target:
                continue
            symbol = case["ticker_at_judgment"]
            sec, factor, rank = EXPECTED[symbol]
            envelope = json.loads((SEL / "candidates" / f"{factor}-{score['period']}.json").read_text())
            position = [position for position in envelope["target"]["positions"] if position["security_id"] == sec]
            assert envelope["target_id"] == target and len(position) == 1
            assert position[0]["score"] == score["frozen_score"] and position[0]["rank"] == rank
            assert position[0]["target_weight"] == score["root_target_weight_if_same_security_and_decision"] == "0.1"
            assert datetime.fromisoformat(envelope["target"]["decision_at"]) == datetime.fromisoformat(case["cutoff_at"])
            matched[symbol] = target
    assert matched.keys() == EXPECTED.keys()
    assert len(result["native_runs"]) == 16
    assert result["canonical_amtx_supplement_readback"]["analysis_eligibility"]["status"] == "NO_ANALYSIS_TARGET"
    assert result["real_qualified_cards"] == result["new_02_analysis_targets"] == result["new_orders"] == 0
    (HERE / "readback.json").write_text(json.dumps({
        "status": "PASS", "replay_exit_code": proc.returncode, "replay_stdout": proc.stdout.splitlines(),
        "exact_target_matches": matched, "verified_source_pins": len(result["source_pins"]),
        "byte_identical_outputs": before,
    }, indent=2) + "\n")
    print("PASS: unchanged replay artifacts, three independent clock and rank joins, and zero admitted targets.")


if __name__ == "__main__":
    main()
