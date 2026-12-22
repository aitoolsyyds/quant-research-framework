"""Re-run the offline native checks and reopen their persisted evidence."""
import json
from hashlib import sha256
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def main():
    dynamic = [HERE / "verification.json", HERE / "research_only_202611_policy_probe.json",
               HERE / "isolated_quote_state/quote_batches.sqlite3",
               *sorted(p for p in HERE.glob("*.json") if p.name.startswith(("MSFT_", "WMT_")))]
    before = {str(p.relative_to(HERE)): digest(p) for p in dynamic}
    job = subprocess.run([sys.executable, "-B", str(HERE / "audit_current.py")], cwd=ROOT,
                         capture_output=True, text=True, check=True)
    assert before == {str(p.relative_to(HERE)): digest(p) for p in dynamic}
    evidence = json.loads((HERE / "verification.json").read_text())
    for ref in evidence["source_pins"]:
        assert digest(Path(ref["path"])) == ref["sha256"]
    assert len(evidence["runs"]) == 18
    proved = {row["result"]["reason"] for row in evidence["runs"] if row["exit_code"] == 2}
    assert proved == {"CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED", "CLOSE_BATCH_NOT_VISIBLE",
                      "OUTSIDE_BOUND_VALIDATION_WINDOW", "ANNOTATION_OR_UNQUALIFIED_CARD"}
    for ticker, subject in evidence["same_security_probes"].items():
        snapshot = json.loads((HERE / f"{ticker}_native_05_snapshot.json").read_text())
        assert set(snapshot["evidence"]) == {"LISTING", "RECENT_OFFICIAL_ISSUER_EVENT"}
        assert "REGULAR_CLOSE" not in snapshot["evidence"]
        assert subject["eligible_firm_quote"] is subject["native_current_score"] is None
        assert all(row["native_01_reasons"] == ["HISTORICAL_LISTING_NOT_ESTABLISHED"] for row in subject["native_cards"])
    quote = evidence["actual_05_local_licensed_quotes"]
    assert quote["native_basis"] == "split_normalized_daily_close" and not quote["stored_raw_prices_in_output"]
    assert len(quote["covered_ticker_dates"]) == 4 and len(quote["real_offer_missing_fields"]) == 8
    score = evidence["native_02_score_proof"]
    assert score["existing_bulk_snapshot_max_trade_date"] < score["nov_month_end_session_date"]
    assert score["current_decision_score"] is score["current_02_root_target"] is None
    assert evidence["new_quote_service_requests"] == evidence["new_02_analysis_targets"] == evidence["orders"] == 0
    (HERE / "readback.json").write_text(json.dumps({
        "status": "PASS", "native_replay_exit_code": job.returncode, "native_replay_stdout": job.stdout.splitlines(),
        "unchanged_replay_products": before, "source_pins_reopened": len(evidence["source_pins"]),
        "native_rejection_reasons": sorted(proved),
    }, indent=2) + "\n", encoding="utf-8")
    print("PASS: preserved hashes, 18 native invocations reproduced, exact blocking stages independently reopened.")


if __name__ == "__main__":
    main()
