"""Source and receipt checks for isolated G3 controls."""

from decimal import Decimal
from hashlib import sha256
import json
from math import isfinite

from .store import PROJECT, digest


MAP = PROJECT / "05_数据与运行支撑/项目地图"
PACK = MAP / "V1.2_P1共用测试包_1.0.0"
TARGET_FILE = MAP / ("同步记录/2026-12-10_V1.2_首轮普通股模拟预检/"
                     "零新增费用_全流程样例/02_target.json")
TARGET_SHA256 = "68121b6c148ff4eb9c95b3e3e0ae4e4789a51e2fb0a7a9551158a23b9080b9b7"
OPEN_ID, GAP_ID = "QUOTE-OPEN-10", "QUOTE-OPEN-12"
RISK_ID = "CONFIG-01"
PORTFOLIO = {"scope": "isolated_portfolio_control", "run_id": "g3-portfolio-control-v1",
             "seed": 1279, "observations": 60, "prices_usd": {"CONTROL_A": 38, "CONTROL_B": 47, "CONTROL_C": 86},
             "scales": [.014, .011, .018], "drifts": [.0002, -.0001, .0004],
             "nav_usd": 10000, "investable_usd": 1800, "limits_pct": {"position": 10, "gross": 30, "drawdown": 6}}


def decode(body):
    return json.loads(body), sha256(body).hexdigest()


def execution_source():
    document, target_sha256 = decode(TARGET_FILE.read_bytes())
    manifest, manifest_sha256 = decode((PACK / "manifest.json").read_bytes())
    fixture, fixture_sha256 = decode((PACK / "fixture.json").read_bytes())
    target = document["target"]
    if (target_sha256 != TARGET_SHA256 or target["scope"] != "synthetic_only"
            or target["manifest_sha256"] != manifest_sha256 or manifest["sha256"]["fixture.json"] != fixture_sha256
            or document["target_id"] != digest(target)):
        raise ValueError("SHADOW_EXECUTION_SOURCE_CHANGED")
    rows = {entry["id"]: entry for group in fixture["records"].values() for entry in group}
    opening, gap = rows[OPEN_ID], rows[GAP_ID]
    if opening["run_id"] != gap["run_id"] or opening["rule_version"] != gap["rule_version"]:
        raise ValueError("SHADOW_EXECUTION_SOURCE_MIXED_RUN")
    reference = {"scope": target["scope"], "run_id": opening["run_id"], "rule_version": opening["rule_version"],
                 "target_id": document["target_id"], "input_manifest_sha256": manifest_sha256,
                 "account_id": target["account_id"], "instrument_id": target["instrument_id"],
                 "config_id": target["config_id"], "policy_sha256": digest(rows[RISK_ID]["data"])}
    return document, {key: row["data"] for key, row in rows.items()}, reference


def portfolio_receipt(result):
    expected = {"scope": PORTFOLIO["scope"], "run_id": PORTFOLIO["run_id"], "input_sha256": digest(PORTFOLIO)}
    if (result["case"] != expected or result["mode"] != "synthetic_analysis_only"
            or result["observations"] != PORTFOLIO["observations"] or result["nav_usd"] != PORTFOLIO["nav_usd"]
            or result["execution_eligible"] is not False):
        raise ValueError("SHADOW_PORTFOLIO_SOURCE_MISMATCH")
    weights, shares = result["weights_within_investable_budget"], result["share_proposal"]
    prices = PORTFOLIO["prices_usd"]
    if (prices.keys() != weights.keys() or prices.keys() != result["volatility_contributions"].keys()
            or not shares.keys() <= prices.keys()
            or not all(type(qty) is int and qty > 0 for qty in shares.values())):
        raise ValueError("SHADOW_PORTFOLIO_INVALID_PROPOSAL")
    notionals = {name: qty * prices[name] for name, qty in shares.items()}
    cash = result["unallocated_from_investable_budget_usd"]
    nav = PORTFOLIO["nav_usd"]
    weight_limit = PORTFOLIO["limits_pct"]["position"] / 100 * nav / PORTFOLIO["investable_usd"]
    position_pct = (Decimal(max(notionals.values(), default=0)) * 100) / nav
    accepted = result["native_03_snapshot_check"]
    rejected = result["native_03_limit_denial"]
    if (cash < 0 or cash + sum(notionals.values()) != PORTFOLIO["investable_usd"]
            or not all(0 <= value <= weight_limit + 1e-10 for value in weights.values())
            or abs(sum(weights.values()) - 1) > 1e-10
            or position_pct > PORTFOLIO["limits_pct"]["position"]
            or not isfinite(result["cvar_95_daily"])
            or not all(isfinite(value) for value in result["volatility_contributions"].values())
            or Decimal(accepted["observed_maximum"]["max_position_pct"]) != position_pct
            or rejected["code"] != "POSITION_CONCENTRATION_EXCEEDED"
            or Decimal(rejected["observed_pct"]) != position_pct or Decimal(rejected["limit_pct"]) != 1
            or result["packages"][1]["version"] != "7.4.1" or result["packages"][1]["license"] != "BSD-3-Clause"):
        raise ValueError("SHADOW_PORTFOLIO_READBACK_MISMATCH")
    return expected


def execution_receipt(result):
    target, rows, reference = execution_source()
    instrument = rows[reference["instrument_id"]]
    shadow, native = result["execution"], result["native_03_comparison"]
    if (result["case"] != reference or result["execution_eligible"] is not False
            or shadow["mode"] != "synthetic_l2_shadow" or native["mode"] != reference["scope"]
            or (shadow["manifest_sha256"], shadow["instrument_id"], shadow["limit_price"], shadow["venue"])
            != (reference["input_manifest_sha256"], reference["instrument_id"], target["target"]["buy_price_cap"],
                instrument["venue"])
            or shadow["target_id"] != reference["target_id"]
            or any(native[key] != reference[key] for key in ("target_id", "account_id", "config_id", "policy_sha256"))
            or shadow["native_ledger_writes"] != 0 or native["same_target_and_quotes_agreed"] is not True):
        raise ValueError("SHADOW_EXECUTION_SOURCE_MISMATCH")
    unknown, cancelled, gap = (native[key] for key in ("after_committed_send_restart",
                                                       "after_fill_duplicate_and_cancel", "gap_rejection"))
    for receipt in (unknown, cancelled, gap):
        ledger = {key: value for key, value in receipt.items() if key != "ledger_id"}
        if (receipt["ledger_id"] != digest(ledger)
                or any(receipt[key] != reference[key] for key in ("scope", "target_id", "account_id", "config_id"))):
            raise ValueError("SHADOW_NATIVE_LEDGER_MISMATCH")
    match = shadow["partial_then_cancel"]
    fill, cancellation = match["events"]
    gap_case = shadow["price_gap_rejected"]
    opening_cash = Decimal(rows[target["target"]["position_id"]]["cash"])
    intended = Decimal(target["target"]["target_quantity"])
    units = Decimal(fill["shares"])
    fee = Decimal(fill["commission"].split()[0])
    opening_price = Decimal(rows[OPEN_ID]["open_price"])
    if (match["quote_id"] != OPEN_ID or gap_case["quote_id"] != GAP_ID
            or [match["ask"], gap_case["ask"]] != [rows[OPEN_ID]["open_price"], rows[GAP_ID]["open_price"]]
            or fill["type"] != "fill" or cancellation["type"] != "cancel"
            or units != Decimal(cancelled["quantity"]) or units != Decimal(rows[OPEN_ID]["available_qty"])
            or units + Decimal(match["unfilled_shares"]) != intended
            or Decimal(fill["price"]) != opening_price or Decimal(cancelled["mark_price"]) != opening_price
            or fee != Decimal(cancelled["fees"]) or Decimal(cancelled["cash"]) != opening_cash - units * opening_price - fee
            or unknown["status"] != "QUERY_ORIGINAL" or cancelled["status"] != "PARTIAL_REMAINDER_CANCELLED"
            or Decimal(unknown["reserved_quantity"]) != intended or Decimal(unknown["cash"]) != opening_cash
            or Decimal(cancelled["reserved_quantity"]) != 0
            or gap["status"] != "PRICE_OUT_OF_BOUNDS" or Decimal(gap["quantity"]) != 0 or Decimal(gap["fees"]) != 0
            or Decimal(gap["cash"]) != opening_cash or Decimal(gap_case["unfilled_shares"]) != intended
            or gap_case["events"] != [{"type": "cancel"}]):
        raise ValueError("SHADOW_EXECUTION_READBACK_MISMATCH")
    return {**reference, "native_ledger_ids": [unknown["ledger_id"], cancelled["ledger_id"], gap["ledger_id"]]}
