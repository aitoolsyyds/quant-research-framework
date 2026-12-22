"""Choose a replay window using frozen chronology and verification status fields only."""
import csv
from datetime import datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
S = HERE.parent
MATRIX = S / "wave20/run/window_matrix.csv"
OLD = S / "next_same_pool_full_overlap_202106_candidate/audit_002/RESULT.json"
FIELDS = ("order", "score_months", "from", "to", "source_state", "state", "research_policy", "current_pair_checked")
FACTORS = ("Mom12m", "AssetGrowth")


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def record():
    old = json.loads(OLD.read_bytes())
    prior = {"time": old["original_window"], "months": old["scope"], "order": old["window_order"]}
    end = datetime.fromisoformat(prior["time"][1])
    answer = None
    ruled_out = {}
    with MATRIX.open(newline="") as stream:
        for original in csv.DictReader(stream):
            row = {key: original[key] for key in FIELDS}
            month0 = row["score_months"].split("/")[0]
            if month0 < "202107":
                continue
            start = datetime.fromisoformat(row["from"])
            if start < end:
                ruled_out[row["order"]] = "INTERIOR_EXECUTION_RETURN_WINDOW_OVERLAP"
                continue
            if row["state"] != "VERIFIED_FROZEN_COMPLETE" or row["current_pair_checked"] != "True":
                ruled_out[row["order"]] = "NO_EXACT_ARCHIVED_STRATEGY_PAIR_WITHIN_VALIDATION_CALENDAR"
                continue
            files = MATRIX.parent / row["score_months"].replace("/", "-")
            if not all((files / name / artifact).is_file() for name in FACTORS
                       for artifact in ("03_packet.json", "03_book.json", "04_input.json", "04_report.json", "ledger.sqlite3")):
                ruled_out[row["order"]] = "ARCHIVED_RECEIPT_SET_MISSING"
                continue
            if answer is None:
                answer = row
    if answer is None or prior["months"] != ["202105", "202106", "202107"]:
        raise ValueError("EXACT_DISJOINT_ARCHIVED_SCOPE_UNAVAILABLE")
    result = {"selected_at": datetime.now(timezone.utc).isoformat(), "selected": answer,
              "prior_replay_window_41": prior, "selection_fields": list(FIELDS),
              "rule": "first original window in order from 202107 scoring with nonoverlapping holding-return interval, both archived runs and exact receipts",
              "one_boundary_shared": answer["from"] == prior["time"][1], "excluded": ruled_out,
              "matrix": pin(MATRIX), "earlier_strict_replay": pin(OLD)}
    with (HERE / "SCOPE_SELECTION.json").open("x") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    record()
