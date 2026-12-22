"""Trace the already identified venue and instrument conflicts across the original window."""
from collections import Counter
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
sys.path.insert(0, str(SELECTION / "wave30"))
import merger_reconstruction as native

MONTHS = ("202012", "202101", "202102")


def audit():
    source = HERE / "RESULT.json"
    assert native.ref(source)["sha256"] == "18606d04542d88f21d7cb739a39e4d0acbc0b1cec36b19ca01fa542dc0d4027f"
    zero_volume = native.read(source)
    evidence = {}
    audited_conflicts = set()
    for seat in zero_volume["per_seat"]:
        venue, kind = seat["historical_venue_evidence"], seat["security_class"]
        if (venue, kind) == ("XNAS", "common"):
            continue
        security = seat["security_id"]
        identity = {"venue": venue, "class": kind, "cusip": seat["historical_cusip"],
                    "symbol": seat["historical_symbol"], "sources": seat["identity_sources"]}
        assert identity == evidence.setdefault(security, identity)
        audited_conflicts.add((seat["score_month"], security))
    assert len(evidence) == 7 and len(audited_conflicts) == 15

    manifest = SELECTION / "wave21/selected_window_seats.csv"
    with manifest.open(newline="", encoding="utf-8") as stream:
        rows = {(row["score_month"], row["security_id"]): row for row in csv.DictReader(stream)}
    assert Counter(month for month, _ in rows) == {"202012": 2590, "202101": 2629, "202102": 2680}
    related = {key: row for key, row in rows.items() if key[1] in evidence}
    extra = set(related) - audited_conflicts
    assert len(related) == 21 and len(extra) == 6 and audited_conflicts <= set(related)
    assert all(related[key]["outcome"] == "COMPLETE_MODELED_SLOT" for key in extra)
    extra_rows = []
    for month, security in sorted(extra):
        record = related[month, security]
        extra_rows.append({key: record[key] for key in ("score_month", "security_id", "membership_ticker",
                          "exchange_at_decision", "category_snapshot", "entry_at", "exit_at", "outcome")})
    comparison = SELECTION / "wave21/comparison.json"
    benchmark = native.read(comparison)
    assert benchmark["selected_window"]["unknown_seats"] == 68 and benchmark["quarterly_full_mother_return"] is None
    strategies = {}
    for name, report in benchmark["original_strategy_reports"].items():
        ledger = native.model.load_json(report["source_book_ref"])
        fills = [fill for event in ledger["events"] for fill in event.get("fills", [])]
        holdings = {security for event in ledger["events"] for security in event["positions"]}
        assert len(fills) == report["fills"]
        hit = {row["security_id"] for row in fills}.intersection(evidence)
        strategies[name] = {"book": report["source_book_ref"], "historical_fills": len(fills),
                            "matching_filled_ids": sorted(hit), "matching_position_ids": sorted(holdings & evidence.keys())}
    return {"status": "ORIGINAL_WINDOW_MEMBERSHIP_SPILLOVER_LOCATED",
            "at": datetime.now(timezone.utc).astimezone().isoformat(), "frozen_seats": len(rows),
            "formal_unknown": 68, "frozen_membership_or_report_modified": False,
            "known_ids_that_need_date_specific_review": evidence,
            "same_ids_all_window_seats": len(related), "already_audited_unpriced_seats": len(audited_conflicts),
            "additional_priced_seats": extra_rows,
            "additional_seats_need_independent_identity_asof_review": True,
            "original_strategy_ledgers": strategies,
            "inputs": [native.ref(path) for path in (source, manifest, comparison)]}


if __name__ == "__main__":
    assert __debug__
    result = audit()
    native.write(HERE / "MODERATOR_MEMBERSHIP_SPILLOVER.json", result)
    print(json.dumps({"status": result["status"], "seats_read": result["frozen_seats"],
                      "related_seats": result["same_ids_all_window_seats"],
                      "already_audited": result["already_audited_unpriced_seats"],
                      "additional_priced": len(result["additional_priced_seats"])}, ensure_ascii=False))
