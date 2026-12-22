"""Replay preregistered public-share SPAC continuations against immutable snapshots."""
from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import date, datetime
from decimal import Decimal, localcontext
import gzip
from html import unescape
from io import StringIO
import json
from pathlib import Path
import re
import sys


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
CONTROL = MAP / "V1.2中控联调"
BOARD = MAP.parents[1] / "因子研究与量化选股"
sys.path[:0] = [str(CONTROL), str(HERE.parent / "wave5")]
from reconcile_cash_cases import (CONTRACT, CONTRACT_SHA, MASTER_SHA, RESEARCH, RESEARCH_SHA,
                                  SPAC, SPAC_SHA, TRACE, TRACE_SHA, checked_bytes, instant,
                                  json_ref, key, parquet, positive, ref, require)


ROUTE = "public_share_vs_rights_and_redemption"
WAVE6 = HERE.parent / "wave6/moderator_recheck_a.json"
CROSS = HERE.parents[1] / "cross/wave4/spac_label_overlays.json"
CALENDAR_BINDINGS = BOARD / "研究推进_2026-12-01/C_程序规则/score_handoff_v1/export/input_bindings.json"
CODEBOOK = BOARD / "研究数据/Sharadar全历史_2026-12-01/field_dictionary.csv"
DENOMINATORS = {"202104": 2848, "202105": 2913, "202106": 2957}
METADATA = {"spacmerger", "tickerchangefrom", "tickerchangeto", "namechangefrom",
            "namechangeto", "sicchangefrom", "sicchangeto", "relation"}
UNIT_EVENTS = {"split", "adrratiosplit", "stockdividend", "splitdividend"}


def single(items):
    value, = items
    return value


def provider(sid):
    return int(sid.removeprefix("SHARADAR:"))


def iso_row(row):
    return dict(row, date=str(row["date"]))


def plain_html(raw):
    return " ".join(unescape(re.sub(r"<[^>]+>", " ", raw.decode())).split())


def verify_notice(case):
    reference = ref(HERE / case["local_exchange_notice"])
    text = plain_html(checked_bytes(reference))
    first = date.fromisoformat(case["first_market_date"])
    rendered_date = f"{first:%B} {first.day}, {first.year}"
    old_cusip, new_cusip = case["old_cusip"], case["new_cusip"]
    old_ticker, new_ticker = case["old_ticker"], case["new_ticker"]
    paired = (f"Current CUSIP: {old_cusip} New CUSIP: {new_cusip} "
              f"Current Symbol: {old_ticker} New Symbol: {new_ticker} ")
    separate = (f"CUSIP#: {old_cusip} Symbol: {old_ticker} " in text
                and f"CUSIP#: {new_cusip} Symbol: {new_ticker} " in text)
    require((paired in text or separate) and rendered_date in text
            and "warrant" in text.casefold() and "unit" in text.casefold(),
            f"{old_ticker}/{new_ticker} exchange identity or distinct classes unverified")
    return reference


def price_evidence(row, trace_row, session, ticker, cusip):
    require(row["open"] == trace_row["open"] and row["ticker"] == trace_row["ticker"],
            "QUOTE_DIFFERS_FROM_ORIGINAL_TRACE")
    entry_open = positive(row["open"])
    return {"historical_ticker": ticker, "historical_cusip": cusip,
            "opening_at_utc": session.isoformat(), "raw_frozen_open_row": row,
            "snapshot_open_usd": str(entry_open), "nominal_open_usd": str(entry_open),
            "nominal_to_snapshot_share_multiplier": "1"}


def case_overlay(case, gap, label, eligible, master, quotes, actions, sessions):
    legal, first = case["legal_close_date"], case["first_market_date"]
    start, end = gap["entry"], gap["exit_at"]
    entry_at, exit_at = sessions[start], sessions[end]
    cutoff = case["redemption_cutoff"]
    require(start < cutoff[:10] < legal <= first < end and legal in sessions and first in sessions
            and (len(cutoff) == 10 or entry_at < datetime.fromisoformat(cutoff) < sessions[first]),
            "LEGAL_CLOSE_MARKET_TRANSITION_OR_CUTOFF_OUTSIDE_WINDOW")
    require(instant(label["signal_available_at"]) < entry_at
            and all(instant(label[field]) == at for field, at in (
                ("entry_at", entry_at), ("expected_entry_at", entry_at),
                ("exit_at", exit_at), ("expected_exit_at", exit_at))),
            "ORIGINAL_SIGNAL_OR_CALENDAR_CHANGED")
    require(gap["label_status"] == label["label_status"] == "action_unresolved"
            and label["return_unit"] == "decimal" and label["forward_return"] == ""
            and not gap["missing_open_sides"] and not gap["fixed_exceptions"]
            and eligible["eligible"] and eligible["exchange_reconstructed"] == "NASDAQ"
            and not eligible["label_availability_filters_membership"], "ORIGINAL_POPULATION_OR_LABEL_CHANGED")
    require(master["currency"] == "USD" and "Common Stock" in master["category"]
            and master["ticker"] == case["new_ticker"]
            and {case["old_cusip"], case["new_cusip"]} <= set(master["cusips"].split()),
            "BOTH_EXCHANGE_IDENTITIES_REQUIRED_IN_FROZEN_MASTER")
    action_window = [row for row in actions if start <= row["date"] <= end]
    require(Counter((row["date"], row["action"]) for row in action_window)
            == Counter((row["date"], row["action"]) for row in gap["actions"])
            and all(row["action"] in METADATA for row in action_window),
            "EXTRA_ECONOMIC_LEG_OR_VENDOR_ACTION_DRIFT")
    require(not any(row["action"] in UNIT_EVENTS for row in actions if row["date"] >= start),
            "SPLIT_OR_UNIT_CHANGE_REQUIRES_A_SEPARATELY_PROVEN_BRIDGE")
    for action, paired_ticker in (("tickerchangefrom", case["old_ticker"]),
                                  ("tickerchangeto", case["new_ticker"])):
        row = single(row for row in action_window if row["action"] == action)
        require(row["date"] == first and row["ticker"] == case["new_ticker"]
                and row["contraticker"] == paired_ticker, "PRICE_LINEAGE_DOES_NOT_MATCH_EXCHANGE")
    require(single(row for row in action_window if row["action"] == "spacmerger")["date"] == first,
            "VENDOR_ACTION_AND_FIRST_MARKET_DATE_DIFFER")

    expected_sessions = {day for day in sessions if start <= day <= end}
    by_date = {row["date"]: row for row in quotes}
    require(len(quotes) == len(by_date) and {start, end} <= by_date.keys() <= expected_sessions,
            "MISSING_EXACT_BOUNDARY_OR_DUPLICATE_QUOTE")
    for row in quotes:
        require(positive(row["closeunadj"]) == positive(row["close"]) == positive(row["closeadj"])
                and row["ticker"] == case["new_ticker"] and row["zero_volume"] is False
                and positive(row["volume"]) and row["field_issue_mask"] == 0
                and positive(row["low"]) <= positive(row["open"]) <= positive(row["high"]),
                "QUOTE_PATH_UNIT_OR_QUALITY_MISMATCH")
    entry = price_evidence(by_date[start], gap["entry_quote"], entry_at,
                           case["old_ticker"], case["old_cusip"])
    exit_mark = price_evidence(by_date[end], gap["exit_quote"], exit_at,
                               case["new_ticker"], case["new_cusip"])
    ratio = positive(case["nominal_successor_shares_per_old_public_share"])
    cash = Decimal(case["cash_per_old_public_share_no_redemption"])
    require(ratio == 1 and cash == 0, "TERMS_OUTSIDE_REGISTERED_NO_REDEMPTION_SCENARIO")
    horizon_cash_equivalent = ratio * positive(exit_mark["snapshot_open_usd"]) + cash
    result = horizon_cash_equivalent / positive(entry["snapshot_open_usd"]) - 1
    return {
        "status": "CONDITIONAL_NO_REDEMPTION_ECONOMIC_OVERLAY",
        "period": case["period"], "security_id": case["security_id"], "horizon_id": "1m",
        "return_unit": "decimal", "original_label_state": label["label_status"],
        "original_forward_return": None, "frozen_signal_at": instant(label["signal_available_at"]).isoformat(),
        "old_class": case["old_class"], "successor_class": case["new_class"],
        "legal_close_date": legal, "first_successor_open_at": sessions[first].isoformat(),
        "redemption_cutoff": cutoff, "redemption_cash_alternative": case["elected_cash_redemption"],
        "legal_route": case["legal_route"], "ratio": str(ratio),
        "cash_in_continuation_business_terms_usd": str(cash),
        "entry": entry, "exit": exit_mark, "checked_frozen_quote_row_count": len(quotes),
        "calendar_session_count_inclusive": len(expected_sessions),
        "vendor_actions": action_window, "frozen_security_currency": "USD",
        "position_economic_mark_at_horizon_usd": str(horizon_cash_equivalent),
        "gross_economic_return_decimal": str(result), "sources": case["sources"],
        "exchange_notice": verify_notice(case), "actual_account_election": None,
        "actual_securities_credited_at": None, "actual_open_exit_fill_at": None,
        "actual_cash_available_at": None, "use_in_signal_or_research_feature": False,
    }


def remaining_route(row, open_rows, has_same_day_close):
    window_event = single(event["date"] for event in row["actions"] if event["action"] == "spacmerger")
    if row["missing_open_sides"]:
        return "EXACT_BOUNDARY_OPEN_AND_HISTORICAL_LISTING_REQUIRED"
    if has_same_day_close or window_event in (row["entry"], row["exit_at"]):
        return "LEGAL_CLOSE_OR_FIRST_MARKET_SESSION_AT_BOUNDARY"
    if any(Decimal(str(bar["closeunadj"])) != Decimal(str(bar["close"])) for bar in open_rows.values()):
        return "ADDITIONAL_SHARE_UNIT_BRIDGE_REQUIRED"
    return "UNREVIEWED_ORDINARY_SHARE_TERMS_BATCH_CAP"


def build():
    refs = {
        "boundary_triage_sources": ref(HERE / "boundary_evidence.json"),
        "preregistered_policy": ref(HERE / "policy.json", "0d8b780ed066626d3770d8ddcf318cfe358bce6443ee98cb180e5fc19be3b8e6"),
        "public_terms": ref(HERE / "public_terms.json"),
        "gap_trace": ref(TRACE, TRACE_SHA), "prior_wave6_independent_replay": ref(WAVE6, "0bcd242a741c95c56616a2145a2690225c803f3b5805cc21c06b5590617ef018"),
        "prior_MAPS_NAUT": ref(CROSS, "4c917885cd0d580fb4a670841761de14550a0f35de38996cef62b3520f472d41"),
        "prior_BRPA": ref(SPAC, SPAC_SHA), "formal_contract": ref(CONTRACT, CONTRACT_SHA),
        "frozen_replay": ref(RESEARCH, RESEARCH_SHA), "calendar_bindings": ref(CALENDAR_BINDINGS),
        "vendor_price_dictionary": ref(CODEBOOK),
    }
    boundary_notes, policy, official, trace, wave6, cross, brpa, contract, frozen, cal = [
        json_ref(reference) for name, reference in refs.items() if name != "vendor_price_dictionary"]
    source = trace["sources"]
    remaining = {key(row): row for row in wave6["inventory"]["remaining"]}
    original_gaps = {key(row): row for row in trace["gaps"]}
    spac = {k: row for k, row in original_gaps.items() if row["resolution_route"] == ROUTE}
    prior_spac = {(row["period_id"], row["security_id"]) for row in cross["label_overlays"]}
    prior_spac.add((brpa["period_id"], brpa["security_id"]))
    selected = {key(case): case for case in official["cases"]}
    require(len(original_gaps) == 81 and len(remaining) == 62 and len(spac) == 39
            and prior_spac == {tuple(entry.split("/")) for entry in policy["already_separate"]}
            and len(prior_spac) == 3 and spac.keys() <= remaining.keys()
            and len(selected) == len(official["cases"]) == policy["maximum_new_cases"] == 8
            and selected.keys() == {tuple(entry.split("/")) for entry in policy["candidates"]}
            and selected.keys() <= spac.keys() - prior_spac
            and trace["source_report_sha256"] == RESEARCH_SHA
            and all(source[name] == contract["inputs"][name] for name in ("quotes", "actions")),
            "SCOPE_REFERENCE_OR_PREVIOUS_CASE_MISMATCH")
    expected_labels = {}
    denominators = {}
    valid = {}
    for period, reference in frozen["label_refs"].items():
        labels = [row for row in csv.DictReader(StringIO(checked_bytes(reference).decode()))
                  if row["horizon_id"] == "1m"]
        require(len({row["security_id"] for row in labels}) == len(labels), "DUPLICATED_FROZEN_DENOMINATOR")
        denominators[period] = len(labels)
        valid[period] = sum(row["label_status"] == "valid" for row in labels)
        expected_labels.update({(period, row["security_id"]): row for row in labels
                                if (period, row["security_id"]) in selected})
    require(denominators == DENOMINATORS and wave6["inventory"]["eligible_denominators"] == denominators
            and wave6["inventory"]["original_valid_counts"] == valid, "DENOMINATOR_CHANGED")
    eligibility_ref = contract["inputs"]["eligibility"]
    ids = sorted({provider(k[1]) for k in selected})
    eligible_rows = parquet(eligibility_ref, ["score_month", "security_id", "eligible",
                                             "exchange_reconstructed", "label_availability_filters_membership"],
                            [("permaticker", "in", ids), ("score_month", "in", [202105, 202106])])
    eligibility = {(str(row["score_month"]), row["security_id"]): row for row in eligible_rows}
    require(len(eligibility) == len(eligible_rows), "DUPLICATE_ELIGIBILITY")
    master_ref = ref(Path(source["quotes"]["path"]).with_name("security_master_native.csv"), MASTER_SHA)
    master = list(csv.DictReader(StringIO(checked_bytes(master_ref).decode())))
    calendar_ref = cal["calendar"]
    calendar_rows = list(csv.DictReader(StringIO(gzip.decompress(checked_bytes(calendar_ref)).decode())))
    sessions = {row["session_date"]: instant(row["open"]) for row in calendar_rows}
    require(len(sessions) == len(calendar_rows), "NONUNIQUE_FROZEN_SESSIONS")
    price_field = single(row for row in csv.reader(StringIO(checked_bytes(refs["vendor_price_dictionary"]).decode()))
                         if row[:2] == ["stocks", "open"])
    require("Split Adjusted" in price_field[4] and "official exchange opening price" in price_field[5],
            "FROZEN_OPEN_DICTIONARY_UNIT_CHANGED")

    days = [spac[k][field] for k in selected for field in ("entry", "exit_at")]
    quote_table = parquet(source["quotes"], ["permaticker", "date", "ticker", "open", "high", "low",
                   "close", "closeunadj", "closeadj", "volume", "lastupdated", "field_issue_mask", "zero_volume"],
                  [("permaticker", "in", ids), ("date", ">=", date.fromisoformat(min(days))),
                   ("date", "<=", date.fromisoformat(max(days)))])
    still_spac = {k: row for k, row in spac.items() if k not in selected and k not in prior_spac}
    triage_ids = sorted({provider(k[1]) for k in still_spac})
    triage_days = sorted({date.fromisoformat(row[field]) for row in still_spac.values()
                          for field in ("entry", "exit_at")})
    unresolved_quotes = parquet(source["quotes"], ["permaticker", "date", "ticker", "open", "close",
                                "closeunadj", "zero_volume", "field_issue_mask"],
                                [("permaticker", "in", triage_ids), ("date", "in", triage_days)])
    unresolved_grid = {(row["permaticker"], str(row["date"])): iso_row(row) for row in unresolved_quotes}
    require(len(unresolved_grid) == len(unresolved_quotes), "UNRESOLVED_QUOTE_GRID_AMBIGUOUS")

    actions = parquet(source["actions"], ["permaticker", "date", "action", "ticker", "contraticker",
                      "value", "economic_role", "official_unittype", "source_unit_mode"],
                     [("permaticker", "in", ids)])
    with localcontext() as context:
        context.prec = 40
        output = []
        for k, case in selected.items():
            sid = provider(k[1])
            gap = spac[k]
            result = case_overlay(case, gap, expected_labels[k], eligibility[k],
                                  single(row for row in master if row["security_id"] == k[1]),
                                  [dict(iso_row(row), lastupdated=str(row["lastupdated"])) for row in quote_table
                                   if row["permaticker"] == sid and gap["entry"] <= str(row["date"]) <= gap["exit_at"]],
                                  [iso_row(row) for row in actions if row["permaticker"] == sid], sessions)
            output.append(result)
    scoped_remaining = []
    for k, row in still_spac.items():
        marks = {side: unresolved_grid[provider(k[1]), row[field]]
                 for side, field in (("entry", "entry"), ("exit", "exit_at"))
                 if (provider(k[1]), row[field]) in unresolved_grid}
        require({side for side in ("entry", "exit") if side not in marks}
                == set(row["missing_open_sides"]), "UNRESOLVED_OPEN_PRESENCE_DIFFERS_FROM_TRACE")
        note = boundary_notes.get("/".join(k))
        same_day = k in {("202106", "SHARADAR:110532"), ("202106", "SHARADAR:632013")}
        scoped_remaining.append({
            "period": k[0], "security_id": k[1], "entry": row["entry"], "exit": row["exit_at"],
            "original_label_state": row["label_status"],
            "vendor_ticker": (row["entry_quote"] or row["exit_quote"])["ticker"],
            "vendor_events": row["actions"], "remaining_need": remaining_route(row, marks, same_day),
            "frozen_boundary_quote_evidence": marks, "public_evidence": note,
            "missing_open_sides": row["missing_open_sides"], "research_estimate": None})
    ordinary_and_quote = [row for k, row in remaining.items() if k not in spac]
    combined_periods = Counter(row["period"] for row in scoped_remaining + ordinary_and_quote)
    return {"status": "EIGHT_CONDITIONAL_NO_REDEMPTION_ECONOMIC_OVERLAYS",
            "policy_id": policy["policy_id"], "denominators": denominators, "frozen_valid_counts": valid,
            "open_basis_dictionary": price_field, "original_frozen_missing": 81,
            "prior_wave6_accounting_missing": 62, "prior_SPAC_separate": sorted(f"{p}/{s}" for p,s in prior_spac),
            "new_SPAC_cases": len(output), "remaining_if_new_wave_applied_without_three_prior_SPAC": 62-len(output),
            "remaining_SPAC_after_combining_all_SPAC_supplements": len(still_spac),
            "remaining_all_routes_if_combined": sum(combined_periods.values()),
            "remaining_combined_by_period": dict(combined_periods),
            "remaining_combined_by_route": dict(Counter([ROUTE] * len(still_spac)
                                               + [row["route"] for row in ordinary_and_quote])),
            "full_same_pool_return": None, "overlays": output, "remaining_SPAC": scoped_remaining,
            "inputs": {**refs, **source, "security_master": master_ref, "eligibility": eligibility_ref,
                       "calendar": calendar_ref, "label_files": frozen["label_refs"]}}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_STAY_IN_WAVE7")
    report = build()
    with args.output.resolve().open("x", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, ensure_ascii=False, allow_nan=False)
        handle.write("\n")
