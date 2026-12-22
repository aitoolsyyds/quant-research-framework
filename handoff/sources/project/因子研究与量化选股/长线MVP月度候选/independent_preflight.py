"""Bind the current 2026 features-only handoff before any independent outcome access."""

import argparse
from collections import Counter
from datetime import datetime
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from custom_gross_audit import bound_rows
from eligibility_preflight import feature_dates_source
from fsds_coverage import OUT, POLICY, RULE_FILE, require_external_output, sha, write_csv
from history import inputs, schedule
from latest_month_inputs import session_supplement
from monthly import read_panel
from price_clock_audit import roster
from research import best_available, load_rule

NOVEMBER_TRIAL = OUT / "2026-11-按最新财报核对表出榜演练"
METADATA_ASSUMPTION = "LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION"
PAIRED_EXCHANGE_EVIDENCE = "PAIRED_EXCHANGE_EVENTS_PLUS_LIFE"


def observed_november_features(rule_sha, expected_day):
    """Read the newest November diagnostic without treating its late download as historical proof."""
    month = "2026-11"
    panel = NOVEMBER_TRIAL / "绑定最新财报的试跑输入.csv"
    rows, source = read_panel(panel, month)
    if (len(rows) != 400 or len({r["security_id"] for r in rows}) != 400
            or source["frozen_rule_sha256"] != rule_sha or source["outcomes_read"] is not False
            or source["historical_delivery_verified"] is not False
            or any(r["gp_actual_available_utc"] for r in rows)):
        raise ValueError("The November diagnostic does not bind to the frozen independent inputs")
    calendar = inputs.calendar()
    sessions, positions, ends = schedule(calendar)
    last = ends[month]
    cutoff = calendar[sessions[positions[last] + 1]][1]
    if last.isoformat() != expected_day or any(
            r["month_end"] != expected_day or datetime.fromisoformat(r["cutoff_utc"]) != cutoff for r in rows):
        raise ValueError("The recent November price snapshot uses a different calendar clock")
    _, archive_end = feature_dates_source()
    dated, supplement = session_supplement(OUT / "2026-11-30-Sharadar日行情补档", expected_day, archive_end)
    if (supplement != source["feature_session_supplement"]
            or datetime.fromisoformat(supplement["actual_receipt_utc"]) <= cutoff):
        raise ValueError("The November late-session quote evidence changed")
    quotes = set(dated["ticker"])
    projection = inputs.projection()
    projected = {projection[int(row["security_id"].split(":")[1])] for row in rows}
    if len(projected) != 400 or not projected <= quotes:
        raise ValueError("The November archive is missing an end-of-month seat or price reference")
    momentum = sum(bool(r["momentum"]) for r in rows)
    scoreable = sum(bool(r["momentum"] and best_available([r], cutoff, trial=True)) for r in rows)
    proof_path = NOVEMBER_TRIAL / "出榜核验.json"
    proof = json.loads(proof_path.read_text())
    if (proof["input_sha256"] != sha(panel) or proof["input_manifest_sha256"] != sha(panel.with_suffix(".json"))
            or proof["rule_sha256"] != rule_sha or proof["outcomes_read"] is not False
            or proof["historical_delivery_verified"] is not False or proof["scoreable"] != scoreable
            or datetime.fromisoformat(proof["fiscal_actual_last_receipt_utc"]) <= cutoff):
        raise ValueError("The recent diagnostic does not reconcile to its stated feature coverage")
    return rows, momentum, scoreable, {
        "panel_sha256": source["history_csv_sha256"], "panel_manifest_sha256": sha(panel.with_suffix(".json")),
        "session_receipt_sha256": supplement["receipt_sha256"], "receipt_utc": supplement["actual_receipt_utc"],
        "cutoff_utc": cutoff.isoformat(), "historical_delivery_verified": False,
        "trial_board_proof_sha256": sha(proof_path),
    }


def evaluate():
    rule = load_rule(require_frozen=True)
    rule_sha = sha(RULE_FILE)
    roster_rows, roster_digests = roster()
    roster_index = {(r["month"], r["security_id"]): r for r in roster_rows}
    price, price_receipt = bound_rows(
        ("2026行情档案时点逐股核查", "2026行情档案时点覆盖"), "evidence_sha256"
    )
    accounting, accounting_receipt = bound_rows(
        ("2026主表商品与服务成本逐股补证", "2026主表商品与服务成本覆盖"), "evidence_sha256"
    )
    vendor, vendor_receipt = bound_rows(
        ("2026供应商档案时点逐股核查", "2026供应商档案时点覆盖"), "evidence_sha256"
    )
    if (price.keys() != roster_index.keys() or accounting.keys() != vendor.keys()
            or accounting.keys() != {key for key in roster_index if key[0] < "2026-10"}
            or price_receipt["input_panel_sha256"] != roster_digests
            or vendor_receipt["source_panel_sha256"] != accounting_receipt["bound_baseline_sha256"]):
        raise ValueError("Independent input evidence refers to different rosters or snapshots")
    for receipt in (price_receipt, accounting_receipt, vendor_receipt):
        if receipt["frozen_rule_sha256"] != rule_sha or receipt["outcomes_read"] is not False:
            raise ValueError("Wrong rule or evidence examined outcomes")
    dates_path = OUT / "2026资格与行情可行性.json"
    dates = json.loads(dates_path.read_text())
    if dates["frozen_rule_sha256"] != rule_sha or dates["outcomes_opened"] is not False:
        raise ValueError("Trading date evidence refers to a different freeze")

    results = []
    november_receipt = None
    for month_record in dates["months"]:
        compact = str(month_record["month"])
        month = f"{compact[:4]}-{compact[4:]}"
        group = [key for key in roster_index if key[0] == month]
        if month < "2026-11" and len(group) != 400:
            raise ValueError(f"Incomplete feature roster: {month}")
        observed = Counter()
        membership = Counter(roster_index[key]["eligibility_basis"] for key in group)
        for key in group:
            feature, quote = roster_index[key], price[key]
            if feature["cutoff_utc"] != quote["cutoff_utc"] or feature["month_end"] != month_record["session"]:
                raise ValueError(f"Price input clock mismatch for {key}")
            official = accounting.get(key)
            available_arithmetic = (
                bool(official["prior_public_ratio"] or official["new_ratio_candidate"] == "True")
                if official is not None else bool(feature["fiscal_ratio"])
            )
            momentum = feature["momentum"] not in ("", None)
            numeric = momentum and available_arithmetic
            price_proof = quote["snapshot_receipt_before_cutoff"] == "True"
            # Current input lacks a separately verified availability receipt for the exact fiscal value.
            # A filing acceptance timestamp or a vendor snapshot download cannot supply that certification.
            fiscal_time = feature.get("gp_actual_available_utc")
            fiscal_proof = (
                feature.get("gp_clock_status") == "VERIFIED_ARCHIVE" and bool(fiscal_time)
                and datetime.fromisoformat(fiscal_time) <= datetime.fromisoformat(feature["cutoff_utc"])
            )
            observed["raw_momentum"] += momentum
            observed["arithmetic_with_both"] += numeric
            observed["price_receipt_on_time"] += price_proof
            observed["fiscal_exact_availability"] += fiscal_proof
            observed["both_values_and_verified_clocks"] += numeric and price_proof and fiscal_proof
            observed["archive_revisions_after_cutoff"] += bool(
                int(quote["momentum_dates_updated_after"]) or int(quote["liquidity_dates_updated_after"])
            )
        roster_size = len(group)
        has_end_quote = bool(month_record["has_exact_session_quote"])
        if month == "2026-11":
            november, observed["raw_momentum"], observed["arithmetic_with_both"], november_receipt = (
                observed_november_features(rule_sha, month_record["session"])
            )
            roster_size = len(november)
            has_end_quote = True
            membership = Counter(row["eligibility_basis"] for row in november)
        if month < "2026-10":
            stats = accounting_receipt["months"][month]
            if observed["arithmetic_with_both"] != stats["prior_confirmed"] + stats["new_ratio_candidates"]:
                raise ValueError(f"Arithmetic candidate count differs for {month}")
        required = math.ceil(400 * POLICY["minimum_scoreable_fraction"])
        days_ready = month_record["source_reaches_observation_end"]
        scoreable = observed["both_values_and_verified_clocks"] if rule["holdout_thresholds"][
            "require_verified_historical_input_clocks"] else observed["arithmetic_with_both"]
        missing = []
        if roster_size != 400:
            missing.append("DATED_ROSTER_NOT_COMPLETE")
        if not has_end_quote:
            missing.append("MONTH_END_QUOTE_MISSING")
        if not days_ready:
            missing.append("OBSERVATION_END_QUOTE_DATE_MISSING")
        if observed["arithmetic_with_both"] < required:
            missing.append("TWO_INDICATOR_ARITHMETIC_BELOW_THRESHOLD")
        if scoreable < required:
            missing.append("PIT_INPUT_COVERAGE_BELOW_THRESHOLD")
        assumed = membership[METADATA_ASSUMPTION]
        event_based = membership[PAIRED_EXCHANGE_EVIDENCE]
        results.append({
            "month": month, "month_end": month_record["session"], "planned_outcome_end": month_record["planned_observation_end"],
            "source_reaches_planned_outcome_end": days_ready, "dated_roster": roster_size,
            "roster_metadata_assumption": assumed, "roster_paired_exchange_and_life_evidence": event_based,
            "roster_other_or_unknown_basis": roster_size - assumed - event_based,
            "raw_momentum": observed["raw_momentum"], "two_indicator_arithmetic_candidates": observed["arithmetic_with_both"],
            "price_receipt_before_cutoff": observed["price_receipt_on_time"],
            "roster_seats_with_price_archive_revisions_after_cutoff": (
                observed["archive_revisions_after_cutoff"] if group else None
            ),
            "fiscal_exact_availability_evidence": observed["fiscal_exact_availability"],
            "both_indicators_with_verified_clocks": observed["both_values_and_verified_clocks"],
            "minimum_scoreable": required, "ready": not missing, "missing": "|".join(missing),
        })
    minimum = rule["holdout_thresholds"]["minimum_months"]
    ready = sum(row["ready"] for row in results)
    report = {
        "state": "READY_FOR_OUTCOME_VALIDATION" if ready >= minimum else "SEALED_INPUTS_INCOMPLETE",
        "outcomes_read": False, "months_meeting_input_requirements": ready, "minimum_months": minimum,
        "frozen_rule_sha256": rule_sha, "calendar_eligibility_receipt_sha256": sha(dates_path),
        "panel_sha256": roster_digests, "price_clock_evidence_sha256": price_receipt["evidence_sha256"],
        "fiscal_arithmetic_evidence_sha256": accounting_receipt["evidence_sha256"],
        "vendor_clock_evidence_sha256": vendor_receipt["evidence_sha256"],
        "november_trial_feature_evidence": november_receipt,
        "diagnostic_coverage": {
            "months_with_full_reconstructed_roster": sum(row["dated_roster"] == 400 for row in results),
            "months_with_enough_numeric_candidates": sum(
                row["two_indicator_arithmetic_candidates"] >= row["minimum_scoreable"] for row in results
            ),
            "months_with_any_on_time_price_receipt": sum(row["price_receipt_before_cutoff"] > 0 for row in results),
            "months_with_any_verified_fiscal_time": sum(row["fiscal_exact_availability_evidence"] > 0 for row in results),
            "roster_seats_reconstructed_using_metadata_assumption": sum(row["roster_metadata_assumption"] for row in results),
            "roster_seats_with_paired_exchange_and_life_evidence": sum(
                row["roster_paired_exchange_and_life_evidence"] for row in results
            ),
        },
        "scope": "Calendar endpoint availability checks the archive date only. Forward opens, label coverage, "
                 "benchmark returns and investment usefulness are not evaluated by this command.",
    }
    return report, results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-ready", action="store_true", help="Exit 2 unless inputs meet the frozen coverage gate")
    args = parser.parse_args()
    require_external_output(OUT)
    report, results = evaluate()
    with TemporaryDirectory(prefix=".independent-preflight-", dir=OUT) as directory:
        panel = Path(directory) / "2026独立复查开封条件逐月.csv"
        receipt = Path(directory) / "2026独立复查开封条件.json"
        write_csv(panel, results)
        report["evidence_sha256"] = sha(panel)
        receipt.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        receipt.replace(OUT / receipt.name)
    print(json.dumps(report, ensure_ascii=False))
    return 2 if args.require_ready and report["months_meeting_input_requirements"] < report["minimum_months"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
