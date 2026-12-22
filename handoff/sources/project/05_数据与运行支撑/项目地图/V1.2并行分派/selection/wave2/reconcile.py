"""Publish one scoped research label and replay the original three AssetGrowth targets."""
from argparse import ArgumentParser
import csv
from datetime import date
from decimal import Decimal
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from selection import (
    CONTRACT, CONTRACT_SHA, body_sha, checked_bytes, dump, file_sha,
    instant, read_json, require,
)
from diagnostics import REPORT, REPORT_MANIFEST_SHA

MODERATOR = HERE.parents[2] / "V1.2中控联调"
COST_SOURCE = MODERATOR / "historical_cost_replay.json"
COST_SHA = "6c0f5bd17fe03bdc7ca7aadbe17f01bbbab896bbc21324ca8e15702b68ecd2ac"
REPLAY_SHA = "14d639adb6e70f1ae2c9d311e937804ff263e9f3d48a5d399095961e373d099b"
SECURITY = "SHARADAR:121393"
PERMATICKER = 121393
PERIOD = "202104"
ENTRY = "2021-05-03T13:30:00+00:00"
EXIT = "2021-06-01T13:30:00+00:00"
SCORE = "2021-04-30T20:00:01+00:00"
POLICY_ID = "V1.2_BRPA_PUBLIC_COMMON_DO_NOT_TENDER_SELL_AT_NEXT_OPEN_V1"


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_sha(path)}


def parquet(reference, filters):
    return pq.read_table(BytesIO(checked_bytes(reference)), filters=filters).to_pylist()


def one_csv(reference, **filters):
    reader = csv.DictReader(StringIO(checked_bytes(reference).decode()))
    row, = [row for row in reader if all(row[key] == val for key, val in filters.items())]
    return row


def label():
    require(file_sha(CONTRACT) == CONTRACT_SHA, "CONTRACT_HASH_MISMATCH")
    require(file_sha(REPORT / "source_manifest.json") == REPORT_MANIFEST_SHA, "REPORT_HASH_MISMATCH")
    contract = read_json(CONTRACT)
    source = read_json(REPORT / "source_manifest.json")
    require(source["plan"]["contract"]["sha256"] == CONTRACT_SHA, "PLAN_NOT_FROZEN")
    inputs = contract["inputs"]
    label_ref, = [item for item in source["C_consumed_outputs"]
                  if item["path"].endswith("/202104/labels.csv")]
    wealth_ref, = [item for item in source["C_consumed_outputs"]
                   if item["path"].endswith("/202104/wealth_status.csv")]
    previous = one_csv(label_ref, security_id=SECURITY, horizon_id="1m")
    wealth = one_csv(wealth_ref, security_id=SECURITY, horizon_id="1m")
    require(previous["label_status"] == wealth["valuation_status"] == "action_unresolved"
            and previous["forward_return"] == "" and wealth["unknown_economic_event"] == "True"
            and wealth["unit_error"] == "True", "ORIGINAL_UNRESOLVED_LABEL_MISMATCH")
    plan, = parquet(inputs["plans"], [("period_id", "==", PERIOD), ("security_id", "==", SECURITY),
                                       ("horizon_id", "==", "1m")])
    for name, expected in (("signal_available_at", SCORE), ("expected_entry_at", ENTRY),
                           ("expected_exit_at", EXIT)):
        require(instant(previous[name]).isoformat() == plan[name] == expected,
                "LEAKAGE_OR_CHANGED_ECONOMIC_WINDOW")

    master_path = Path(inputs["quotes"]["path"]).with_name("security_master_native.csv")
    master_ref = {"path": str(master_path), "bytes": 12672898,
                  "sha256": "d2e27eda5c7ac49ad91d2602a3ab04d79e8f997006d63b4386ae2b3ed5b4d928"}
    common = one_csv(master_ref, security_id=SECURITY)
    unit = one_csv(master_ref, security_id="SHARADAR:634236")
    terms_path = HERE / "public_terms.json"
    terms = read_json(terms_path)
    ordinary = terms["ordinary_share"]
    split = terms["later_reverse_split"]
    require(common["ticker"] == ordinary["after_symbol"] and common["currency"] == "USD"
            and set(common["cusips"].split()) == {ordinary["before_cusip"], ordinary["after_cusip"],
                                                   split["post_cusip"]}
            and "Common Stock Primary Class" in common["category"]
            and unit["ticker"] == terms["unit"]["symbol"] and unit["cusips"] == terms["unit"]["cusip"]
            and ordinary["old_brpa_common_in_issuer_closing_rollforward"]
            - ordinary["redemptions_in_issuer_rollforward"]
            == ordinary["continuing_brpa_common_in_issuer_rollforward"], "COMMON_AND_UNIT_IDENTITY_FAILED")
    eligible, = parquet(inputs["eligibility"], [("score_month", "==", int(PERIOD)),
                                                     ("security_id", "==", SECURITY)])
    require(eligible["eligible"] and eligible["exchange_reconstructed"] == "NASDAQ"
            and not eligible["label_availability_filters_membership"], "FROZEN_PIT_ELIGIBILITY_FAILED")

    start, end = instant(ENTRY).date(), instant(EXIT).date()
    actions = parquet(inputs["actions"], [("permaticker", "==", PERMATICKER)])
    merger_day = date.fromisoformat(terms["business_combination_close_date"])
    switch_day = date.fromisoformat(terms["market_effective_date"])
    in_window = sorted((str(row["date"]), row["action"], row["contraticker"])
                       for row in actions if start <= date.fromisoformat(row["date"]) <= end)
    require(len(in_window) == 8 and {action for _, action, _ in in_window} == {
        "relation", "spacmerger", "tickerchangefrom", "tickerchangeto", "namechangefrom",
        "namechangeto", "sicchangefrom", "sicchangeto"
    } and (str(merger_day), "relation", unit["ticker"]) in in_window
      and (str(switch_day), "spacmerger", "N/A") in in_window
      and (str(switch_day), "tickerchangefrom", ordinary["before_symbol"]) in in_window
      and (str(switch_day), "tickerchangeto", ordinary["after_symbol"]) in in_window,
      "ADDITIONAL_OR_DIFFERENT_IN_WINDOW_ACTION_REQUIRES_REVIEW")
    later_action, = [row for row in actions if row["action"] == "split"]
    factor = Decimal(split["post_shares_per_pre_share"])
    require(str(later_action["date"]) == split["market_effective_date"]
            and Decimal(later_action["value"]) == factor and start < merger_day < switch_day < end
            < date.fromisoformat(terms["optional_cash_conversion"]["extended_deadline_date"])
            < date.fromisoformat(later_action["date"]), "SPLIT_OR_REDEMPTION_CHRONOLOGY_MISMATCH")

    quotes = sorted(parquet(inputs["quotes"], [("permaticker", "==", PERMATICKER),
                                                ("date", "in", [start, end])]), key=lambda row: row["date"])
    first, last = quotes
    require([row["date"] for row in quotes] == [start, end], "EXPECTED_EXACT_BOUNDARY_DATES")
    endpoints = []
    for row, as_of, symbol, cusip in zip(
            quotes, [ENTRY, EXIT], [ordinary["before_symbol"], ordinary["after_symbol"]],
            [ordinary["before_cusip"], ordinary["after_cusip"]], strict=True):
        opening, nominal_close, adjusted_close = (Decimal(str(row[col]))
                                                  for col in ("open", "closeunadj", "close"))
        require(all(value.is_finite() and value > 0 for value in (opening, nominal_close, adjusted_close))
                and row["ticker"] == common["ticker"] and row["field_issue_mask"] == 0
                and not row["zero_volume"] and nominal_close / adjusted_close == factor,
                "QUOTE_UNIT_OR_QUALITY_MISMATCH")
        endpoints.append({
            "open_at_utc": as_of, "exact_effective_ticker": symbol, "exact_effective_cusip": cusip,
            "vendor_snapshot_ticker": row["ticker"], "split_adjusted_open": str(opening),
            "inferred_2021_nominal_open": str(opening * factor),
            "nominal_close": str(nominal_close), "split_adjusted_close": str(adjusted_close),
            "nominal_to_adjusted_price_factor": str(factor), "supplier_last_updated": str(row["lastupdated"]),
            "daily_volume_positive": True,
        })
    ratio = Decimal(str(last["open"])) / Decimal(str(first["open"]))
    require(Decimal(endpoints[1]["inferred_2021_nominal_open"])
            / Decimal(endpoints[0]["inferred_2021_nominal_open"]) == ratio
            and ordinary["nominal_shares_after_per_share_before_if_not_tendered"] == "1",
            "HOLDING_MULTIPLIER_OR_OPEN_RETURN_INCONSISTENT")
    cash = terms["optional_cash_conversion"]
    paid_per_share = Decimal(cash["reported_public_share_cash_paid_total_usd"]) / ordinary["redemptions_in_issuer_rollforward"]
    require(paid_per_share == Decimal(cash["estimated_usd_per_public_share_at_2021_04_23"]),
            "PUBLIC_REDEMPTION_AGGREGATE_MISMATCH")
    return {
        "status": "VALID_UNDER_EXPLICIT_RESEARCH_POLICY", "policy_id": POLICY_ID,
        "security_id": SECURITY, "period_id": PERIOD, "horizon_id": "1m", "return_unit": "decimal",
        "signal_available_at": SCORE, "entry_at": ENTRY, "exit_at": EXIT,
        "original_label_state": previous["label_status"], "original_label_return": None,
        "scope": "post_outcome_corporate_action_scenario_only",
        "policy": {
            "cash_conversion_election": "DO_NOT_ELECT_OR_TENDER_BEFORE_OR_AFTER_SALE",
            "entry_asset": "BRPA_ORDINARY_COMMON_ONLY",
            "exit_asset": "ONE_CONTINUING_NRXP_COMMON_AT_FROZEN_OPEN_MARK_PER_ENTERED_SHARE",
            "cash_distribution_usd_per_snapshot_share": "0",
            "units_or_sep_rights_or_warrants_held": False, "opens_are_not_fills": True,
        },
        "adjusted_share_qty_multiplier": "1", "exit_price_multiple": str(ratio),
        "forward_return": str(ratio - 1), "endpoints": endpoints,
        "issuer_historical_redemptions": {"shares": ordinary["redemptions_in_issuer_rollforward"],
                                         "amount_usd": cash["reported_public_share_cash_paid_total_usd"],
                                         "aggregate_amount_per_redeemed_share": str(paid_per_share),
                                         "observed_on_strategy_account": False,
                                         "valuation_if_elected_at_window_exit": None},
        "in_window_vendor_actions": in_window,
        "supplier_snapshot_id": contract["snapshot_id"],
        "sources": {"original_label": label_ref, "original_wealth": wealth_ref, "security_master": master_ref,
                    "quotes": inputs["quotes"], "actions": inputs["actions"], "plans": inputs["plans"],
                    "eligibility": inputs["eligibility"], "contract": ref(CONTRACT),
                    "historical_report_manifest": ref(REPORT / "source_manifest.json"),
                    "official_terms_register": ref(terms_path)},
    }


def replay(overlay):
    require(file_sha(COST_SOURCE) == COST_SHA and file_sha(MODERATOR / "historical_cost_replay.py") == REPLAY_SHA,
            "FROZEN_COST_RUN_MISMATCH")
    sys.path.insert(0, str(MODERATOR))
    from historical_cost_replay import replay as replay_cost_model

    original = read_json(COST_SOURCE)
    require(original["results"]["AssetGrowth"]["issues"] == [
        {"period": PERIOD, "security_id": SECURITY, "reason": "action_unresolved"}
    ], "ADDITIONAL_UNRESOLVED_ASSET_GROWTH_LABELS")
    periods = original["inputs"]["AssetGrowth"]
    target_refs = []
    for batch in periods:
        path = HERE.parent / "candidates" / f"AssetGrowth-{batch['period']}.json"
        target = read_json(path)
        weights = {item["security_id"]: float(item["target_weight"]) for item in target["target"]["positions"]}
        require(file_sha(path) == batch["target_file_sha256"]
                and target["target_id"] == batch["target_id"] == body_sha(target["target"])
                and weights == batch["weights"] and len(weights) == 10, "FROZEN_SELECTION_CHANGED")
        target_refs.append(ref(path))
    first = periods[0]
    require(first["period"] == PERIOD and first["entry"] == ENTRY and first["exit"] == EXIT
            and set(first["weights"]) - set(first["marks"]) == {SECURITY}
            and set(first["weights"]) - set(first["cash_yields"]) == {SECURITY}
            and all(SECURITY not in later["weights"] for later in periods[1:]),
            "OVERLAY_NOT_EXACTLY_SINGLE_EXITING_HELD_NAME")
    first["marks"][SECURITY] = float(overlay["exit_price_multiple"])
    first["cash_yields"][SECURITY] = float(overlay["policy"]["cash_distribution_usd_per_snapshot_share"])
    for batch in periods:
        require(set(batch["weights"]) == set(batch["marks"]) == set(batch["cash_yields"]),
                "UNRESOLVED_ECONOMIC_LABELS_REMAIN")
    return {
        "status": "THREE_PERIOD_RESEARCH_REPLAY_UNDER_NO_TENDER_POLICY", "factor": "AssetGrowth",
        "policy_id": POLICY_ID, "initial_usd": original["initial_usd"], "target_refs": target_refs,
        "parent_inputs": ref(COST_SOURCE), "parent_cost_model": ref(MODERATOR / "historical_cost_replay.py"),
        "same_pool_base_status": "STILL_INCOMPLETE",
        "reused_policy_assumptions": original["assumptions"],
        "sole_new_slot": {"period": PERIOD, "security_id": SECURITY, "forward_return": overlay["forward_return"]},
        "inputs": periods, "scenarios": [replay_cost_model(periods, rate) for rate in (0, 5, 10, 20, 50)],
    }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_STAY_IN_WAVE2")
    overlay = label()
    report = replay(overlay)
    args.output.mkdir(exist_ok=False)
    dump(args.output / "label_overlay.json", overlay)
    dump(args.output / "asset_growth_replay.json", report)
