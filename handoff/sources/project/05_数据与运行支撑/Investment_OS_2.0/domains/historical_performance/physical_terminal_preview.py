"""Read the two independently checked SPY physical outcomes in the opt-in research view."""

from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

from .admitted import PROJECT
from performance import document, instant, money, require


SOURCE = Path("05_数据与运行支撑/项目地图/V1.2并行分派/assets/spy_physical_approved_receipt_candidate")
RESULT_SHA256 = "ad98e633fff2e272fe430589511ff2ac3a8919a78f227269c94d6ed36158a703"
PREFIX = "spy-physical-fixture-"
CASES = {
    PREFIX + "exercise": "SPY 实物期权 · 隔离行权交割",
    PREFIX + "nonexercise": "SPY 实物期权 · 隔离确认不行权",
}
REPORT_SCOPE = "isolated_physical_receipt_fixture_only"
SERIES = "OSI:SPY   241220C00440000"


def read_pinned(name, expected):
    path = PROJECT / SOURCE / name
    body = path.read_bytes()
    check = sha256(body).hexdigest()
    require(check == expected, "PHYSICAL_TERMINAL_FIXTURE_HASH_MISMATCH")
    return json.loads(body), {"path": str(SOURCE / name), "sha256": check}


def prepare(case):
    require(case in CASES, "ASSET_RESEARCH_PREVIEW_UNKNOWN")
    approved, snapshot = read_pinned("RESULT.json", RESULT_SHA256)
    catalog_sha = approved["fixture_authority_sha256"]
    catalog, authority = read_pinned("fixture_catalog.json", catalog_sha)
    require(approved["status"] == "ISOLATED_CANDIDATE_ONLY_FORMAL_AUTHORITY_AND_REAL_RECEIPTS_MISSING"
            and approved["actual_account_authority"] is None
            and approved["original_2023_account_outcome_still_unresolved"] is True
            and catalog["scope"] == REPORT_SCOPE and catalog["live_order_authority"] is False,
            "PHYSICAL_TERMINAL_FIXTURE_AUTHORITY_MISMATCH")
    exercise = case == PREFIX + "exercise"
    branch, account_case = ("delivered", "fixture-exercise") if exercise else ("nonexercise", "fixture-contrary")
    fixture = catalog["cases"][account_case]
    event = approved["candidate"][branch + "_03_event"]
    report = approved["candidate"][branch + "_04_report"]
    state, detail = event["state"], event["detail"]
    assumptions = report["execution_assumptions"]
    expected = ("deliver_shares", "RECEIPT_PHYSICAL_DELIVERY_POSTED", 3, 100, -4400000, "50500.00") if exercise else (
        "do_not_exercise", "RECEIPT_CONFIRMED_NOT_EXERCISED", 1, 0, 0, "51000.00")
    require((event["kind"], state["status"], event["seq"], state["shares"], detail["cash_delta_cents"],
             report["closing_nav"]) == expected
            and detail["share_delta"] == state["shares"] and state["unresolved_contracts"] == 0
            and state["reserved_cash_cents"] == state["settlement_receivable_cents"] == 0
            and detail["evidence_scope"] == "isolated_receipt_fixture"
            and event["case"] == account_case and fixture["series"] == SERIES
            and report["scope"] == REPORT_SCOPE and report["report_publisher"] == "04"
            and fixture["account_id"] == report["account_id"] and report["currency"] == "USD"
            and (event["ledger_id"], event["seq"]) == (report["source_ledger_id"], report["event_upper_seq"])
            and instant(event["at"]) <= instant(report["first_input_complete_at"])
            and assumptions["fixture_only"] is True and assumptions["live_order_authority"] is False
            and assumptions["approved_fixture_sha256"] == catalog_sha and report["fees"] == "0.00"
            and all(b["status"] == "missing" for b in report["benchmarks"].values()),
            "PHYSICAL_TERMINAL_FIXTURE_BINDING_MISMATCH")
    return {
        "case": case,
        "scope": "isolated_research_preview_only",
        "report": report,
        "evidence": {"instrument_id": SERIES, "fixture": snapshot, "fixture_authority": authority,
                     "source_ledger_id": event["ledger_id"], "event_upper_seq": event["seq"],
                     "terminal_event_sha256": document(event)[1]},
        "physical_terminal": {"status": state["status"], "account_id": fixture["account_id"],
                              "recorded_at": event["at"], "shares": state["shares"],
                              "cash_delta": money(Decimal(detail["cash_delta_cents"]).scaleb(-2)),
                              "formal_admission": False, "broker_activity": False},
        "checkpoints": [{"kind": event["kind"], "business_date": event["at"][:10],
                         "available_cash": money(Decimal(state["cash_cents"]).scaleb(-2)), "receivable_exact": "0.00",
                         "position_quantity": state["shares"], "unit_multiplier": 1,
                         "cumulative_fees": report["fees"]}],
    }
