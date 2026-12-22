"""Read the frozen research inputs and write two scoped SPAC outcome overlays to stdout."""

import csv
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
from hashlib import sha256
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
PROJECT = MAP.parents[1]
BOARD = PROJECT / "因子研究与量化选股"
sys.path.insert(0, str(MAP / "V1.2并行分派/selection"))
from selection import CONTRACT, CONTRACT_SHA, checked_bytes, instant


TRACE = MAP / "V1.2中控联调/same_pool_gap_trace.json"
EVAL = MAP / "V1.2中控联调/historical_cost_replay.json"
TERMS = HERE / "public_terms.json"
PERIOD = "202105"
PRIOR = "SHARADAR:121393"
ROUTE = "public_share_vs_rights_and_redemption"
CODEBOOK = BOARD / "研究数据/Sharadar全历史_2026-12-01/field_dictionary.csv"
CALENDAR_BINDINGS = BOARD / "研究推进_2026-12-01/C_程序规则/score_handoff_v1/export/input_bindings.json"
KNOWN_ACTIONS = {"tickerchangefrom", "tickerchangeto", "namechangefrom", "namechangeto",
                 "sicchangefrom", "sicchangeto", "spacmerger", "relation"}


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(ref):
    return json.loads(checked_bytes(ref))


def parquet(ref, columns, filters):
    return pq.read_table(BytesIO(checked_bytes(ref)), columns=columns, filters=filters,
                         use_threads=False, pre_buffer=False).to_pylist()


def price(value):
    result = Decimal(str(value))
    assert result.is_finite() and result > 0
    return result


def single(rows):
    row, = rows
    return row


def label(case, scoped_gap, original, quote_rows, action_rows, sessions):
    security = case["security_id"]
    market_date = date.fromisoformat(case["market_effective_date"])
    legal_date = date.fromisoformat(case["legal_close_date"])
    start, end = date.fromisoformat(scoped_gap["entry"]), date.fromisoformat(scoped_gap["exit_at"])
    redeemed_deadline = datetime.fromisoformat(case["redemption_deadline_ny"]).astimezone(timezone.utc)
    entry_at, exit_at = sessions[start], sessions[end]
    assert start < legal_date <= market_date < end
    assert entry_at < redeemed_deadline < sessions[market_date] < exit_at
    assert instant(original["signal_available_at"]) < entry_at
    for field, required in (("expected_entry_at", entry_at), ("expected_exit_at", exit_at),
                            ("entry_at", entry_at), ("exit_at", exit_at)):
        assert instant(original[field]) == required
    assert original["label_status"] == "action_unresolved" and not original["forward_return"]
    assert scoped_gap["label_status"] == original["label_status"]
    assert not scoped_gap["missing_open_sides"] and not scoped_gap["fixed_exceptions"]

    exchange_ref = pin(HERE / case["exchange_html"])
    html = checked_bytes(exchange_ref).decode(errors="replace")
    for token in ("Class A", case["old_cusip"], case["new_cusip"], case["old_ticker"], case["new_ticker"]):
        assert token in html, (security, token)
    action_kinds = Counter(row["action"] for row in action_rows)
    assert action_kinds.keys() <= KNOWN_ACTIONS, (security, action_kinds)
    for action, ticker in (("tickerchangefrom", case["old_ticker"]), ("tickerchangeto", case["new_ticker"])):
        change = single(row for row in action_rows if row["action"] == action)
        assert change["contraticker"] == ticker and change["ticker"] == case["new_ticker"]
        assert date.fromisoformat(change["date"]) == market_date
    transaction = single(row for row in action_rows if row["action"] == "spacmerger")
    assert date.fromisoformat(transaction["date"]) == market_date
    assert Counter((row["date"], row["action"]) for row in action_rows) == Counter(
        (row["date"], row["action"]) for row in scoped_gap["actions"])

    quotes_by_day = {row["date"]: row for row in quote_rows}
    assert len(quotes_by_day) == len(quote_rows)
    quoted = []
    for day, actual_ticker, cusip, trace_quote in (
        (start, case["old_ticker"], case["old_cusip"], scoped_gap["entry_quote"]),
        (end, case["new_ticker"], case["new_cusip"], scoped_gap["exit_quote"]),
    ):
        row = quotes_by_day[day]
        assert row["field_issue_mask"] == 0 and row["zero_volume"] is False and price(row["volume"]) > 0
        assert row["ticker"] == case["new_ticker"] and row["open"] == trace_quote["open"]
        adjusted, original_close = price(row["close"]), price(row["closeunadj"])
        unit_factor = original_close / adjusted
        assert unit_factor == 1 and price(row["closeadj"]) == adjusted
        quoted.append({
            "open_at_utc": sessions[day].isoformat(), "historical_ticker": actual_ticker, "historical_cusip": cusip,
            "vendor_snapshot_ticker": row["ticker"], "snapshot_open_usd_per_share": str(price(row["open"])),
            "inferred_nominal_open_usd_per_2021_share": str(price(row["open"]) * unit_factor),
            "adjusted_close": str(adjusted), "unadjusted_close": str(original_close),
            "snapshot_to_historical_price_factor": str(unit_factor), "lastupdated": str(row["lastupdated"]),
            "daily_volume_positive": True,
        })
    for row in quote_rows:
        assert price(row["close"]) == price(row["closeunadj"]) == price(row["closeadj"])

    # The old shareholder does not tender. The independently sourced, case-specific ratio
    # determines terminal security units. The two elected cash redemption amounts never enter wealth.
    in_price, out_price = [Fraction(row["inferred_nominal_open_usd_per_2021_share"]) for row in quoted]
    shares = Fraction(case["continuing_shares_per_outstanding_public_share"])
    assert shares > 0
    gross = shares * out_price / in_price - 1
    with localcontext() as ctx:
        ctx.prec = 34
        forward_return = str(Decimal(gross.numerator) / Decimal(gross.denominator))
    return {
        "scope": "Post-outcome historical research label. A holding of one publicly traded ordinary share is continued without a redemption election in this case.",
        "period_id": PERIOD, "security_id": security, "horizon_id": "1m", "return_unit": "decimal",
        "original_label_state": original["label_status"], "original_label_return": None,
        "policy_condition": case["conditioning"], "official_market_notice": exchange_ref,
        "local_case_terms": pin(TERMS), "entry_at": entry_at.isoformat(), "exit_at": exit_at.isoformat(),
        "first_successor_market_open": sessions[market_date].isoformat(),
        "redeem_election_deadline": redeemed_deadline.isoformat(), "share_multiplier": str(shares),
        "additional_cash_usd": "0", "cash_basis": "Case evidence: no mandatory cash leg for the continuing public share, no cash election in this branch, and no other cashflow event in the bound action snapshot.",
        "adjustment_quotations_checked": len(quote_rows), "endpoints": quoted,
        "action_types": dict(action_kinds), "real_account_exercise_evidence": None, "closing_confirmation_after_entry": True,
        "frozen_signal_at": instant(original["signal_available_at"]).isoformat(),
        "frozen_label_snapshot_at": instant(original["label_as_of"]).isoformat(),
        "overlay_generated_at_utc": datetime.now(timezone.utc).isoformat(), "post_outcome_only": True,
        "gross_forward_return_exact": str(gross), "gross_forward_return": forward_return,
        "observed_fill": False, "label_status": "CONDITIONAL_VALID_RESEARCH_OVERLAY",
    }


def main():
    terms = read(pin(TERMS))["cases"]
    trace = read(pin(TRACE))
    cost = read({"path": str(EVAL), "sha256": trace["source_report_sha256"]})
    contract = read({"path": str(CONTRACT), "sha256": CONTRACT_SHA})
    assert all(contract["inputs"][role] == trace["sources"][role] for role in ("quotes", "actions"))
    source_quotes, source_actions = trace["sources"]["quotes"], trace["sources"]["actions"]
    spacs = [row for row in trace["gaps"] if row["resolution_route"] == ROUTE]
    assert len(spacs) == 39 and len({(row["period"], row["security_id"]) for row in spacs}) == 39
    oneoff = single(row for row in spacs if row["security_id"] == PRIOR)
    prior_ref = pin(MAP / "V1.2并行分派/selection/wave2/run_002/label_overlay.json")
    prior_label = read(prior_ref)
    assert prior_label["security_id"] == PRIOR and prior_label["period_id"] == oneoff["period"]
    term_ids = {case["security_id"] for case in terms}
    assert len(term_ids) == 2 and PRIOR not in term_ids
    cases = {row["security_id"]: row for row in spacs if row["period"] == PERIOD and row["security_id"] in term_ids}
    frozen_label_ref = cost["label_refs"][PERIOD]
    rows = csv.DictReader(StringIO(checked_bytes(frozen_label_ref).decode()))
    frozen = {row["security_id"]: row for row in rows if row["security_id"] in term_ids and row["horizon_id"] == "1m"}
    assert cases.keys() == frozen.keys() == term_ids

    calendar_ref = read(pin(CALENDAR_BINDINGS))["calendar"]
    calendar = csv.DictReader(StringIO(gzip.decompress(checked_bytes(calendar_ref)).decode()))
    sessions = {date.fromisoformat(row["session_date"]): instant(row["open"]) for row in calendar}
    ids = [int(value.split(":")[1]) for value in sorted(term_ids)]
    start = min(date.fromisoformat(row["entry"]) for row in cases.values())
    end = max(date.fromisoformat(row["exit_at"]) for row in cases.values())
    quotes = parquet(source_quotes,
        ["permaticker", "date", "ticker", "open", "close", "closeunadj", "closeadj", "volume",
         "lastupdated", "field_issue_mask", "zero_volume"],
        [("permaticker", "in", ids), ("date", ">=", start), ("date", "<=", end)])
    actions = parquet(source_actions,
        ["permaticker", "date", "action", "ticker", "contraticker", "value", "economic_role"],
        [("permaticker", "in", ids), ("date", ">=", start.isoformat()), ("date", "<=", end.isoformat())])
    dictionary = list(csv.reader(StringIO(CODEBOOK.read_text())))
    open_basis = single(row for row in dictionary if row[:2] == ["stocks", "open"])
    assert "Split Adjusted" in open_basis[4]

    overlays = []
    for case in terms:
        sid = case["security_id"]
        native = int(sid.split(":")[1])
        overlays.append(label(case, cases[sid], frozen[sid],
            [row for row in quotes if row["permaticker"] == native],
            [row for row in actions if row["permaticker"] == native], sessions))

    resolved = {(PERIOD, sid) for sid in term_ids} | {(oneoff["period"], PRIOR)}
    remaining = []
    for row in spacs:
        if (row["period"], row["security_id"]) in resolved:
            continue
        events = [event["date"] for event in row["actions"] if event["action"] == "spacmerger"]
        category = "official_share_terms_and_price_units"
        if row["missing_open_sides"]:
            category = "exact_missing_executable_boundary_quote"
        elif row["entry"] in events or row["exit_at"] in events:
            category = "same_session_market_effective_time_and_share_class"
        remaining.append({
            "period_id": row["period"], "security_id": row["security_id"],
            "vendor_ticker": (row["entry_quote"] or row["exit_quote"] or {}).get("ticker"),
            "remaining_need": category, "spac_event_dates": events, "missing_open_sides": row["missing_open_sides"],
            "label_return": None,
        })
    assert len(remaining) == 36
    print(json.dumps({
        "status": "TWO_CONDITIONAL_REAL_RESEARCH_LABELS_VALIDATED",
        "label_overlays": overlays, "original_spac_gap_count": len(spacs), "prior_case_excluded": prior_ref,
        "new_labels": len(overlays), "remaining_spac_gap_count_excluding_prior_and_new": len(remaining),
        "remaining_by_reason": dict(Counter(row["remaining_need"] for row in remaining)),
        "remaining_by_period": dict(Counter(row["period_id"] for row in remaining)), "remaining": remaining,
        "other_gap_routes": {name: n for name, n in trace["resolution_routes"].items() if name != ROUTE},
        "formal_label_files_written": 0,
        "inputs": [pin(TRACE), pin(EVAL), pin(CONTRACT), pin(CODEBOOK), pin(CALENDAR_BINDINGS), calendar_ref,
                   frozen_label_ref, source_quotes, source_actions, prior_ref, pin(TERMS)],
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
