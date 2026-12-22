"""Locate the underlying gaps in the frozen same-universe open-to-open benchmark."""
import csv
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "V1.2并行分派/selection"))
from selection import CONTRACT, CONTRACT_SHA, checked_bytes, file_sha, require


RESEARCH = HERE / "historical_cost_replay.json"
RESEARCH_SHA = "6c0f5bd17fe03bdc7ca7aadbe17f01bbbab896bbc21324ca8e15702b68ecd2ac"


def parquet(ref, columns, filters):
    return pq.read_table(BytesIO(checked_bytes(ref)), columns=columns, filters=filters,
                         use_threads=False, pre_buffer=False).to_pylist()


def valid_open(quote):
    if quote is None or quote["open"] is None:
        return False
    try:
        value = Decimal(str(quote["open"]))
        return value.is_finite() and value > 0
    except InvalidOperation:
        return False


def audit():
    source = json.loads(checked_bytes({"path": str(RESEARCH), "sha256": RESEARCH_SHA}))
    require(file_sha(CONTRACT) == CONTRACT_SHA, "FORMAL_RESEARCH_CONTRACT_CHANGED")
    contract = json.loads(CONTRACT.read_bytes())
    missing = []
    for period, ref in source["label_refs"].items():
        labels = csv.DictReader(StringIO(checked_bytes(ref).decode()))
        for row in labels:
            if row["horizon_id"] == "1m" and row["label_status"] != "valid":
                require(period == row["period_id"], "LABEL_PERIOD_MISMATCH")
                security = row["security_id"]
                missing.append((period, security, int(security.split(":")[1]), row["label_status"],
                                date.fromisoformat(row["expected_entry_at"][:10]),
                                date.fromisoformat(row["expected_exit_at"][:10])))
    ids = sorted({row[2] for row in missing})
    dates = sorted({value for row in missing for value in row[4:]})
    quotes = parquet(contract["inputs"]["quotes"],
                     ["permaticker", "date", "open", "ticker", "zero_volume", "field_issue_mask"],
                     [("permaticker", "in", ids), ("date", "in", dates)])
    quote_at = {(row["permaticker"], row["date"]): row for row in quotes}
    require(len(quote_at) == len(quotes), "AMBIGUOUS_QUOTE_GRID")
    # Corporate actions occur throughout each holding window, independently of boundary marks.
    actions = parquet(contract["inputs"]["actions"],
                      ["permaticker", "date", "action", "ticker", "economic_role", "allowed_route"],
                      [("permaticker", "in", ids)])
    exceptions = json.loads(checked_bytes(contract["exceptions"]))
    rows = []
    for period, security, provider, status, entry, exit_at in missing:
        left, right = quote_at.get((provider, entry)), quote_at.get((provider, exit_at))
        events = [row for row in actions if row["permaticker"] == provider
                  and entry <= date.fromisoformat(str(row["date"])[:10]) <= exit_at]
        blockers = [row for row in exceptions if row["security_id"] == security
                    and entry.isoformat() < row["event_date"] <= exit_at.isoformat()]
        missing_sides = [side for side, quote in (("entry", left), ("exit", right)) if not valid_open(quote)]
        if status == "missing_quote":
            route = "exact_open_needed" if missing_sides else "reproduce_frozen_wealth_rejection"
        elif any(row["action"] == "spacmerger" for row in events):
            route = "public_share_vs_rights_and_redemption"
        elif events or blockers:
            route = "bind_action_amount_units_entitlement_and_timing"
        else:
            route = "reproduce_action_gate_for_unexplained_row"
        rows.append(dict(period=period, security_id=security, label_status=status, entry=entry.isoformat(),
                         exit_at=exit_at.isoformat(), entry_quote=left, exit_quote=right,
                         missing_open_sides=missing_sides, actions=events, fixed_exceptions=blockers,
                         resolution_route=route))
    rows.sort(key=lambda row: (row["period"], row["security_id"]))
    require(len(rows) == 81 and len(ids) == 71, "FROZEN_GAP_SCOPE_CHANGED")
    return dict(status="GAPS_CLASSIFIED_FROZEN_LABELS_UNCHANGED", source_report_sha256=RESEARCH_SHA,
                sources={name: contract["inputs"][name] for name in ("quotes", "actions")},
                exception_source=contract["exceptions"], period_counts=dict(Counter(row["period"] for row in rows)),
                label_states=dict(Counter(row["label_status"] for row in rows)),
                resolution_routes=dict(Counter(row["resolution_route"] for row in rows)),
                by_missing_side=dict(Counter(side for row in rows if row["label_status"] == "missing_quote"
                                             for side in row["missing_open_sides"])),
                action_codes=dict(Counter(action["action"] for row in rows
                                          if row["label_status"] == "action_unresolved" for action in row["actions"])),
                gaps=rows)


if __name__ == "__main__":
    report = audit()
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str, allow_nan=False))
