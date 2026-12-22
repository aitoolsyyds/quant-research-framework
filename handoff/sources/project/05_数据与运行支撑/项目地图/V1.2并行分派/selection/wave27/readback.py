"""Read all substantive saved outputs, then reproduce proof and hashes offline."""
from collections import Counter
from pathlib import Path
from hashlib import sha256
import json
import subprocess
import sys

from coverage import HERE, ROOT


FILES = ("coverage.json", "candidate_verification.json", "isolated_daily_state/quote_batches.sqlite3")


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def main():
    before = {f: sha(HERE / f) for f in FILES}
    calls = []
    for name in ("coverage.py", "verify_candidate.py"):
        run = subprocess.run([sys.executable, "-B", str(HERE / name)], cwd=ROOT,
                             check=True, capture_output=True, text=True)
        calls.append({"entry": name, "exit_code": run.returncode, "stdout": run.stdout.splitlines()})
    assert before == {f: sha(HERE / f) for f in FILES}
    audit = json.loads((HERE / "coverage.json").read_text())
    gate = json.loads((HERE / "candidate_verification.json").read_text())
    for item in audit["source_pins"] + gate["frozen_readbacks"]:
        assert sha(Path(item["path"])) == item["sha256"]
    assert audit["approved_daily"]["month_end_rows"] == 0
    assert set(audit["approved_daily"]["commands"][0]["output"]) == {"status", "reason"}
    assert audit["approved_daily"]["commands"][0]["output"]["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
    assert audit["month_end_qualification"]["202611_mother_denominator"] is None
    assert audit["frozen_registered_202611_batches"] == gate["real_202611_score_batches"] == 0
    assert all(r["positive_closeadj_rows"] >= 5722 for r in audit["Mom12m"]["required_exact_price_dates"])
    assert audit["Mom12m"]["unrestricted_positive_closeadj_ids_at_all_12_dates"] == 5722
    assert audit["AssetGrowth"]["proven_current_FY_pair_count_for_eligible_pool"] is None
    assert gate["positive_synthetic_control"]["analysis_target"] is None
    assert [v["valid_score_count"] for v in gate["positive_synthetic_control"]["factors"].values()] == [2, 1]
    assert gate["real_entry_cli_refusal"]["output"]["reason"] == "PROSPECTIVE_ADMISSION_NOT_REGISTERED"
    assert len(gate["negative_synthetic_controls"]) == 15
    assert gate["old_native_replay"]["historical_score_rows"] == 13655
    assert not list(HERE.glob("synthetic_controls_*"))
    (HERE / "readback.json").write_text(json.dumps({
        "status": "PASS", "same_artifact_sha256_after_offline_rerun": before,
        "commands": calls, "source_hash_rechecks": len(audit["source_pins"]) + len(gate["frozen_readbacks"]),
        "checked_refusal_reasons": dict(Counter(gate["negative_synthetic_controls"].values())),
    }, indent=2) + "\n", encoding="utf-8")
    print("PASS: three artifacts reproduced byte-for-byte; frozen receipts, source cutoffs and negative controls reopened.")


if __name__ == "__main__":
    main()
