"""Audit exact historical open observations for published research candidates."""
import argparse
from datetime import datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from pathlib import Path
import sys

import pandas as pd

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]
SELECTION = HERE.parent / "V1.2并行分派/selection"
FRAMEWORK = PROJECT / "因子研究与量化选股/研究框架"
sys.path[:0] = [str(SELECTION), str(FRAMEWORK)]
from selection import body_sha, load_source, require
from sharadar_batch import digest, read_bound_source


def numeric(value):
    try:
        n = Decimal(str(value))
    except InvalidOperation:
        return None
    return n if n.is_finite() else None


def audit(target_dir):
    interface, scope = read_bound_source()
    _, _, sessions, _, _ = load_source()
    session_by_date = {row[0]: row[1:] for row in sessions}
    batch_paths = sorted(p for p in target_dir.glob("*.json") if p.name != "receipts.json")
    require(len(batch_paths) == 6, "MISSING_EXPECTED_CANDIDATES")
    entries = []
    for p in batch_paths:
        obj = json.loads(p.read_bytes())
        target = obj["target"]
        require(body_sha(target) == obj["target_id"] and obj["status"] == "TARGET"
                and target["scope"] == "historical_research_only", "CANDIDATE_BINDING_MISMATCH")
        opening, closing = session_by_date[target["session_date"]]
        require(datetime.fromisoformat(target["earliest_execution_at"]) == opening
                and datetime.fromisoformat(target["expires_at"]) == closing
                and datetime.fromisoformat(target["decision_at"]) < opening,
                "CANDIDATE_EXECUTION_TIME_MISMATCH")
        for position in target["positions"]:
            stable_id = position["security_id"]
            key = int(stable_id.removeprefix("SHARADAR:"))
            entries.append({"target_id": obj["target_id"], "factor_id": target["factor_id"],
                            "period_id": target["period_id"], "security_id": stable_id, "permaticker": key,
                            "target_weight": position["target_weight"], "session_date": target["session_date"],
                            "open_at_utc": opening.isoformat(), "source_target_sha256": digest(p)})
    source = Path(interface["datasets"]["quotes"])
    selected_ids = {e["permaticker"] for e in entries}
    data = pd.read_parquet(source, columns=["permaticker", "date", "open", "close", "closeunadj",
                                           "volume", "zero_volume", "field_issue_mask", "ticker"],
                           filters=[("permaticker", "in", sorted(selected_ids))])
    data["date"] = pd.to_datetime(data.date).dt.strftime("%Y-%m-%d")
    dates = {e["session_date"] for e in entries}
    data = data.loc[data.date.isin(dates)]
    require(not data.duplicated(["permaticker", "date"]).any(), "DUPLICATE_EXACT_OPEN")
    grid = data.set_index(["permaticker", "date"]).to_dict(orient="index")
    observations = []
    for entry in entries:
        q = grid.get((entry["permaticker"], entry["session_date"]))
        price = numeric(q["open"]) if q else None
        volume = numeric(q["volume"]) if q else None
        if not q:
            status = "MISSING_EXACT_SESSION_QUOTE"
        elif price is None or price <= 0:
            status = "OPEN_PRICE_INVALID"
        elif volume is None or volume <= 0 or bool(q["zero_volume"]):
            status = "ZERO_OR_UNKNOWN_DAILY_VOLUME"
        else:
            status = "RESEARCH_OPEN_OBSERVED"
        observations.append({**entry, "quote_state": status,
                             "ticker_at_observation": q["ticker"] if q else None,
                             "observed_price": str(price) if price is not None else None,
                             "observed_price_basis": "supplier_snapshot_split_adjusted",
                             "unadjusted_execution_price": None, "intraday_available_size": None})
    return {"scope": "historical_input_audit_only", "dataset": str(source), "source_sha256": digest(source),
            "source_scope": scope, "candidate_positions": len(observations),
            "observed_exact_opens": sum(x["quote_state"] == "RESEARCH_OPEN_OBSERVED" for x in observations),
            "executable_targets": 0,
            "open_items": ["settled account and risk policy binding", "unadjusted execution price or approved consistent unit model",
                           "authoritative actual opening liquidity", "same-security judgment and strategy binding"],
            "observations": observations}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", default=SELECTION / "candidates", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    report = audit(args.candidates)
    with args.output.open("x", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
        f.write("\n")
    print(f"{report['observed_exact_opens']}/{report['candidate_positions']} research opens; no executable targets")
