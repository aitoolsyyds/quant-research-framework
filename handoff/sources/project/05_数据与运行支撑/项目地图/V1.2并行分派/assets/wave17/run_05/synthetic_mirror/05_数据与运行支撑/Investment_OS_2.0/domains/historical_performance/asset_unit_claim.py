"""Open the sealed MCACU conditional claim as a redacted research preview."""
from decimal import Decimal, localcontext
from html import escape
import json
from pathlib import Path

PREFIX = "unit-claim-"
CASE = PREFIX + "mcacu"
LABEL = "MCACU → PLBY 条件转换权利"
REPORT_SCOPE = "historical_research_only"
ROOT = Path("05_数据与运行支撑/项目地图/V1.2并行分派/execution/wave28")
REVIEW = {
    "path": str(ROOT / "moderator_canonical/CANONICAL_READBACK.json"),
    "sha256": "a031a3908e4beb98b5c5b5618d10e6936cd53501180294b5097f4fcbc9254bef",
}
ACCEPTED = {
    "MCACU_03_packet.json": "e0610dee59cd7728892d97d29f19e5a12efefe88b3fe2f4ce43fe1296cc9f0cc",
    "MCACU_03_book.json": "12ca11151c66843fca4de212e7db75636c094906a4bc146c12f5383450d03b9c",
    "MCACU_04_input.json": "a52bc2f1196852bab21c90a37518f53a699ea1862e8bcea26bdc852846ec27d8",
    "MCACU_04_report.json": "efd208d6f5b5396fc1c6ea68921f5bed0bf7936bac354af5cef4896699735a91",
    "run_time.json": "873c14794f0a69ac811753cd2d9bcdf3fa90b13f01d2059caea58bb381269656",
}


def prepare():
    from .asset_research import SCOPE, read_sealed, sealed_database

    from historical_portfolio import hash_body, load_book
    from historical_unit_claim import checked_packet
    from performance import build_report, document, require, timestamp

    def ref(name):
        return {"path": str(ROOT / "accepted" / name), "sha256": ACCEPTED[name]}

    review = json.loads(read_sealed(REVIEW))
    require(review["status"] == "PASS_CANONICAL_03_04_CONDITIONAL_UNIT_VALUATION"
            and review["case"] == "MCACU" and review["formal_pool_admitted"] is False
            and review["actual_broker_delivery_or_cash"] is None
            and review["archived_provenance"] == "no_redemption_and_pro_rata_before_account_rounding",
            "ASSET_RESEARCH_UNIT_CLAIM_REVIEW_MISMATCH")
    sqlite = {"path": str(ROOT / "accepted/ledger.sqlite3"), "sha256": review["sqlite_sha256"]}
    db = sealed_database(sqlite)
    packet = json.loads(read_sealed(ref("MCACU_03_packet.json")))
    rule = checked_packet(packet)
    run = hash_body(packet)
    book = load_book(db, run)
    read_sealed(sqlite)
    require(run == review["run_id"] and book == json.loads(read_sealed(ref("MCACU_03_book.json")))
            and book["config"] == packet["config"] and book["config"]["scope"] == REPORT_SCOPE,
            "ASSET_RESEARCH_UNIT_CLAIM_BOOK_MISMATCH")
    initial, opening, terminal = book["events"]
    terms, claim = packet["proof"], terminal["unit_claim"]
    theoretical_units = terminal["positions"][claim["instrument_id"]]
    require([event["kind"] for event in book["events"]] == ["initial_cash", "rebalance", "unit_claim_valuation"]
            and terms["hold_assumption"] == "common_not_redeemed"
            and terms["rights_allocation_assumption"] == "gross_ratio_before_account_rounding"
            and terms["seat_redemption_actual"] is terms["historical_project_receipt_at"] is None
            and terms["actual_successor_available_to_sell_at"] is claim["successor_sellable_at"] is None
            and terms["cash_available_at"] is claim["actual_cash_at"] is None
            and terms["fractional_delivery_at"] is claim["fractional_delivery_at"] is None
            and Decimal(claim["common_equivalent"]) + Decimal(claim["right_equivalent"]) == Decimal(theoretical_units)
            and terminal["cash"] == opening["cash"] and not terminal.get("fills") and not terminal.get("cash_receivables"),
            "ASSET_RESEARCH_UNIT_CLAIM_RIGHTS_MISMATCH")

    metadata = json.loads(read_sealed(ref("run_time.json")))
    require(metadata["scope"] == "local_research_input_available", "ASSET_RESEARCH_UNIT_CLAIM_CLOCK_SCOPE_MISMATCH")
    first_input_at = metadata["at"]
    ledger = json.loads(read_sealed(ref("MCACU_04_input.json")))
    with localcontext() as context:
        context.prec = 48
        report = build_report(ledger)
    assumptions = report["execution_assumptions"]
    require(report == json.loads(read_sealed(ref("MCACU_04_report.json")))
            and report["report_id"] == review["report_id"] and report["scope"] == REPORT_SCOPE
            and terminal["ledger_id"] == report["source_ledger_id"] == rule["terminal_ledger_id"]
            and report["source_ledger_sha256"] == document(book)[1]
            and report["event_upper_seq"] == terminal["event_upper_seq"]
            and report["first_input_complete_at"] == timestamp(first_input_at)
            and report["valuation_as_of"] == timestamp(terminal["as_of"])
            and report["valuations"][0]["at"] == timestamp(initial["as_of"])
            and assumptions["corporate_actions"] == "ordinary_share_not_redeemed_and_pro_rata_right_before_rounding"
            and all(assumptions[name] is False for name in ("actual_broker_orders", "broker_delivery_verified",
                    "successor_available_to_sell", "portfolio_benchmark_admission", "actual_cash_receipt"))
            and all(row["status"] == "missing" for row in report["benchmarks"].values()),
            "ASSET_RESEARCH_UNIT_CLAIM_REPORT_MISMATCH")
    rows = [{"business_date": row["as_of"][:10], "kind": row["kind"], "event_upper_seq": row["event_upper_seq"],
             "ledger_id": row["ledger_id"], "available_cash": row["cash"], "receivable_exact": "0.00",
             "position_quantity": next(iter(row["positions"].values()), "0"),
             "unit_multiplier": 1, "cumulative_fees": row["fees_to_date"]} for row in book["events"]]
    rights = {"conversion_effective_date": claim["legal_effective_date"],
              "hold_assumption": terms["hold_assumption"], "actual_redemption": terms["seat_redemption_actual"],
              "old_units": claim["original_quantity"], "theoretical_common_shares": claim["common_equivalent"],
              "theoretical_right_shares": claim["right_equivalent"], "total_theoretical_units": theoretical_units,
              "actual_delivered_shares": None, "actual_fractional_delivery_at": claim["fractional_delivery_at"],
              "actual_sellable_shares": None, "actual_sellable_at": claim["successor_sellable_at"],
              "actual_cash_usd": None, "actual_cash_at": claim["actual_cash_at"],
              "historical_project_received_at": terms["historical_project_receipt_at"],
              "formal_pool_admitted": review["formal_pool_admitted"]}
    return {"case": CASE, "scope": SCOPE, "report": report, "checkpoints": rows, "unit_claim": rights,
            "evidence": {"instrument_id": claim["old_security_id"], "successor_security_id": claim["successor_security_id"],
                         "source_run_id": run, "source_ledger_id": terminal["ledger_id"],
                         "source_book_sha256": report["source_ledger_sha256"], "sqlite": sqlite,
                         "report": ref("MCACU_04_report.json"), "replay_receipt": REVIEW}}


def render_card(claim):
    from . import page

    rows = (
        ("合并生效日", claim["conversion_effective_date"]),
        ("估值条件", "普通股未赎回，权利按账户舍入前的比例计量"),
        ("实际是否赎回", "未知"),
        ("原 MCACU 模拟单位", claim["old_units"]),
        ("普通股对应的理论 PLBY 股数", claim["theoretical_common_shares"]),
        ("转换权利对应的理论 PLBY 股数", claim["theoretical_right_shares"]),
        ("舍入前理论经济单位合计", claim["total_theoretical_units"]),
        ("实际交付股数", "未知"),
        ("实际可卖股数", "未知"),
        ("实际可卖时间", "未知"),
        ("实际现金金额与到账时间", "未知"),
        ("正式同池基准", "未计入，沿用正式口径"),
    )
    details = '<dl class="history-details">' + "".join(
        f"<div><dt>{label}</dt><dd>{escape(value)}</dd></div>" for label, value in rows
    ) + "</dl>"
    details += ('<p class="history-body">估值按账户舍入前的理论经济单位计算。'
                '账本最后一行是条件转换估值。项目当年收件时间未知。</p>')
    return page.card(LABEL, details, "asset-unit-claim")
