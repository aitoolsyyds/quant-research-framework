"""Read the native ETF SQLite into the candidate 04 adapter and existing history store."""
import argparse
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
import sys

from verify_dividend import HERE, PROJECT, read, write
from verify_stock import CONTROL, PORTAL


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("stock_run")
    cli.add_argument("dividend_run")
    cli.add_argument("--canonical", action="store_true")
    args = cli.parse_args()
    root = (HERE / args.stock_run).resolve()
    source = (HERE / args.dividend_run).resolve()
    assert root.parent == source.parent == HERE
    assert read(root / "receipt.json")["status"] == "PASS"
    if args.canonical:
        root = PROJECT
    out = source / "report"
    out.mkdir()
    sys.path[:0] = [str(root / CONTROL), str(root / PORTAL)]
    from historical_03_to_04 import build_report, load_book, report_inputs, verify
    from domains.historical_performance.data import Entry, file_sha256, single_view
    from history import PortalHistory
    from performance import instant

    controls = {}
    for directory in ("historical_portal_run_001", "asset_growth_portal_run_001"):
        history = read(root / CONTROL / directory / "portal_receipt.json")["history"]
        original = history["normalized_ledger"]
        stock = history["original_ledger"]
        projected = report_inputs(stock, original["valuations"][0]["available_at"])
        assert projected == original
        assert build_report(projected, history["benchmark_inputs"]) == history["performance"]
        controls[directory] = history["performance"]["report_id"]

    archived = read(source / "sell_on_ex_book.json")
    book = load_book(source / "etf.sqlite3", archived["run_id"])
    assert book == archived
    assert verify(book) == 2
    db = out / "history.sqlite3"
    store = PortalHistory(db)
    native = book["config"]
    run = "history-" + book["run_id"]
    settings = {"account_id": native["account_id"], "strategy_id": native["strategy_id"],
                "currency": "USD", "budget": native["starting_cash"], "max_positions": 1, "max_order_qty": "1000"}
    store.save_draft("asset-draft", settings)
    store.activate("asset-config", "asset-draft")
    store.start_run(run, native["account_id"], native["strategy_id"], store.now(),
                    source_run_id=book["run_id"], historical_replay=True)
    ledger = report_inputs(book, store.now())
    report = build_report(ledger)
    assert report["closing_nav"] == book["events"][-1]["nav_exact"] and report["fees"] == "196.07"
    ex = next(row for row in ledger["valuations"] if row["as_of"] == "2021-06-18T13:30:00Z")
    at_ex = next(row for row in report["valuations"] if row["at"] == ex["as_of"])
    receivable, = ex["positions"]
    assert receivable["kind"] == "cash_receivable" and Decimal(receivable["mark"]["price"]) > 0
    assert Decimal(at_ex["cash"]) < Decimal(at_ex["nav"])
    publication = store.publish(run, ledger, book)
    assert store.publish(run, ledger, book) == publication
    at = publication["feedback_available_at"]
    before = (instant(at) - timedelta(microseconds=1)).isoformat()
    display = Entry("isolated-etf", "SPY ETF 研究模拟", run, db, file_sha256(db))
    assert single_view(display, before)["feedback"]["status"] == "not_yet_available"
    visible = single_view(display, at)
    assert visible["feedback"]["status"] == "available" and visible["report"]["closing_nav"] == report["closing_nav"]
    assert visible["report"]["source_ledger_id"] == book["events"][-1]["ledger_id"]
    assert PortalHistory(db).history(run)["normalized_ledger"] == ledger
    assert PortalHistory(db).history(run)["original_ledger"] == book
    write(out / "ledger_input.json", ledger)
    write(out / "report.json", report)
    write(out / "portal_view.json", visible)
    write(out / "receipt.json", {"status": "PASS_ISOLATED_NATIVE_04_AND_PORTAL_HISTORY",
                                 "stock_control_reports_identical": controls, "report_id": report["report_id"],
                                 "closing_nav": report["closing_nav"], "fees": report["fees"],
                                 "publication": publication, "visible_from": at,
                                 "before_publication": "not_yet_available",
                                 "formal_catalog_or_admission": "not_registered"})


if __name__ == "__main__":
    main()
