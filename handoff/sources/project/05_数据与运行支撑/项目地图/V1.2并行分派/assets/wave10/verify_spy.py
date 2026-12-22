"""Read the original SPY evidence and test the unmodified 02, 03 and 04 entries."""
import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from spy_quote_evidence import HERE, PROJECT, LANES, checked, extract, require, sha


PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
CONTROL = PROJECT / LANES.parent / "V1.2中控联调"
STOCK = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
MODEL = PROJECT / LANES / "assets/wave2/moderator_canonical_dividend"
ETF_02 = PROJECT / LANES / "assets/wave7/moderator_joint/read_only_etf_receipt.json"
ETF_SOURCE = PROJECT / LANES / "assets/wave5/latest_02/receipt.json"
ETF_MARKET = PROJECT / LANES / "research/wave2/run/etf_for_03.json"
ETF_IDENTITY = PROJECT / LANES / "assets/wave6/wave6_verified_01/identity_inventory.json"
POLICY_SCOPE = PROJECT / LANES.parent / "2026-12-05/制作规格/07_配置确认与实施细节.md"
PINNED = {
    ETF_02: "1459b73f626b8d8559f1a4a714069a6966fe1d039407b81219fa453d297699d1",
    ETF_SOURCE: "c40b17e5338b59ac49f3e81c58c83de1a9d3a845b67475ee70b8027e96bad7e6",
    ETF_IDENTITY: "a3eb731a7dc696bec191e9d7c63fbf9ebc3500cd92f383fd1e1de7534c820a6a",
    ETF_MARKET: "de8fcf03828bae6941a415cdceb04c45ccaf2c88baa1c40145430d5c52c34160",
    POLICY_SCOPE: "c852b0649af01390f8b9ec89bfa69046c53575016bc54fe30d20cce35cf73521",
    MODEL / "sell_on_ex.json": "84e6156734620274ab96d3c56ec92bc2c7350b33790cc59773532c50b97316d4",
    MODEL / "sell_on_ex_book.json": "f894a74268f0a66bef3d45b39e2575a2352ef799b55000dc37010f3da7e2ff2c",
    MODEL / "canonical_04/report.json": "909d9ef0d0f1e78c375f8d93be9da224e780f878db5bef5dfa55ff3f7ce6ac70",
}
MOM12 = STOCK / "Mom12m_report.json"


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def model_replay(action, out):
    sys.path[:0] = [str(CONTROL), str(NATIVE)]
    from historical_03_to_04 import build_report, load_book, persist, report_inputs, verify

    db = out / "research_2021.sqlite3"
    for path in (db, *(db.with_name(db.name + suffix) for suffix in ("-wal", "-journal", "-shm"))):
        require(not path.is_symlink() and (not path.exists() or (path.is_file() and path.stat().st_nlink == 1)),
                "ISOLATED_ACCOUNTING_DATABASE_REQUIRED")
    frozen = read(MODEL / "sell_on_ex_book.json")
    packet = read(MODEL / "sell_on_ex.json")
    if action == "reopen":
        book = load_book(db, frozen["run_id"])
    else:
        book = persist(db, packet)
    assert book == frozen and verify(book) == 2
    old_report = read(MODEL / "canonical_04/report.json")
    ledger = report_inputs(book, old_report["first_input_complete_at"])
    report = build_report(ledger)
    assert report == old_report
    assert report["closing_nav"] == "99054.94" and report["fees"] == "196.07"
    postings = [(event, posting) for event in book["events"] for posting in event.get("dividend_postings", [])]
    (ex, accrual), (pay, payment) = postings
    assert accrual["stage"] == "accrue" and payment["stage"] == "pay"
    assert ex["as_of"] == "2021-06-18T13:30:00Z" and pay["as_of"] == "2021-07-30T20:00:00Z"
    assert Decimal(accrual["cash_credit"]) == 0 and accrual["receivable_change"] == "321.625243072125"
    assert payment["cash_credit"] == "321.63"
    assert not book["events"][-1]["positions"] and Decimal(book["events"][-1]["cash_receivables_total"]) == 0
    return {"run_id": book["run_id"], "book": book, "ledger": ledger, "report": report,
            "accrual": {"as_of": ex["as_of"], "posting": accrual},
            "pay": {"as_of": pay["as_of"], "posting": payment}}


def snapshot_open(receipt):
    import pyarrow.parquet as pq

    recent = receipt["evidence"]
    funds = recent["known_vendor_receipts"]["funds"]
    fund_path = checked(funds)
    raw_manifest = fund_path.parent.parent / "download_manifest.json"
    assert sha(raw_manifest) == receipt["funds_manifest_sha256"]
    manifest_row, = [row for row in read(raw_manifest)["tables"] if row["table"] == "funds"]
    assert manifest_row["status"] == "DOWNLOADED" and manifest_row["bytes"] == fund_path.stat().st_size
    assert all(manifest_row[field] == funds[field] for field in ("sha256", "requested_at", "completed_at"))
    prices = fund_path.parent.parent / "clean/funds.parquet"
    checked({"path": str(prices.relative_to(PROJECT)),
             "sha256": "0f0afcb212c427fca35cacb610f469b104ecb5a73fba9c9b5488112ea0e55f70"})
    open_ref = recent["next_session_open_reference"]
    table = pq.read_table(prices, filters=[("ticker", "=", "SPY"), ("date", "=", open_ref["session_date"])])
    row, = table.to_pylist()
    assert Decimal(row["open"]) == Decimal(open_ref["vendor_open_usd"])
    assert not set(table.column_names).intersection({"bid", "ask", "bid_size", "ask_size", "quote_time"})
    assert datetime.fromisoformat(open_ref["session_open_at"]) < datetime.fromisoformat(funds["completed_at"])
    assert open_ref["timestamp_received_by_at_open"] is open_ref["auction_order_cutoff"] is open_ref["executable_qty"] is None
    assert open_ref["execution_eligible"] is False
    return {**open_ref, "official_daily_fields": table.column_names, "daily_bar": row,
            "raw_funds": funds, "available_for_execution": False}


def db_manifest(path):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        tables = [name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        info = {}
        for name in tables:
            if name in {"portfolio_runs", "portfolio_events", "replay_admissions", "replay_risk_denials", "replay_review_evidence"}:
                info[name] = db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        if "portal_records" in tables:
            info["portal_records_by_kind"] = dict(db.execute("SELECT kind,COUNT(*) FROM portal_records GROUP BY kind"))
    return info


def audit(out):
    out.mkdir()
    inputs = dict(PINNED)
    for path, digest in PINNED.items():
        assert sha(path) == digest, path
    state = out / "state"
    state.mkdir()
    db_sources = {
        "feedback_receipts.sqlite3": ETF_02.parent / "state/feedback_receipts.sqlite3",
        **{name: STOCK / "state" / name for name in ("policies.sqlite3", "admitted_history.sqlite3")},
    }
    for name, path in db_sources.items():
        inputs[path] = sha(path)
        shutil.copyfile(path, state / name)
    mutable = {name: sha(state / name) for name in db_sources}
    before_state = {name: db_manifest(state / name) for name in db_sources}
    commands = []

    def run(label, *args, expected_exit=0, reason=None):
        argv = [sys.executable, "-B", *map(str, args)]
        result = subprocess.run(argv, cwd=PORTAL, text=True, capture_output=True, timeout=60)
        assert result.returncode == expected_exit, (label, result.returncode, result.stdout, result.stderr)
        reply = json.loads(result.stdout)
        if reason is not None:
            assert reply.get("reason") == reason, (label, reply)
        commands.append({"probe": label, "argv": argv, "exit_code": result.returncode, "reply": reply})
        return reply

    etf = read(ETF_02)
    first = etf["received_at"]
    earlier = (datetime.fromisoformat(first) - timedelta(microseconds=1)).isoformat()
    feedback = ("-m", "domains.historical_performance.feedback", "--state-dir", state, "read-etf-observation",
                "--receipt-id", etf["receipt_id"])
    run("02_before_actual_receipt", *feedback, "--as-of", earlier, expected_exit=2, reason="RESEARCH_RECEIPT_NOT_VISIBLE")
    assert run("02_at_actual_receipt", *feedback, "--as-of", first) == etf
    assert run("02_new_process_same_receipt", *feedback, "--as-of", first) == etf
    assert etf["analysis_target"] is etf["order_target"] is None and etf["execution_eligible"] is False
    assert etf["order_authorization"] is False

    source = read(ETF_SOURCE)
    quote = extract(first)
    daily = snapshot_open(source)
    instrument = read(ETF_MARKET)["instrument"]
    inventory = read(ETF_IDENTITY)
    assert inventory["authorized_strategy_membership"] is None
    assert (instrument["instrument_id"], instrument["listing_mic"], instrument["currency"], instrument["share_unit"]) == (
        etf["security_id"], etf["listing_mic"], etf["currency"], "one_fund_share")
    quote_path = out / "observed_underlying_quote.json"
    write(quote_path, quote)
    assert not quote["execution_eligible"] and quote["observation_precedes_decision_context"]
    assert datetime.fromisoformat(daily["session_open_at"]) < datetime.fromisoformat(first)

    replay = ("-m", "domains.user_config.replay", "--policy-db", state / "policies.sqlite3")
    for label, path in (("02_observation_as_03_packet", ETF_02),
                        ("cboe_underlying_demo_as_03_packet", quote_path),
                        ("older_book_fixture_as_03_packet", MODEL / "sell_on_ex.json")):
        run(label, *replay, "start", "--policy-scope", "value", "--packet", path, "--packet-sha256", sha(path),
            expected_exit=2, reason="HISTORICAL_PACKET_NOT_APPROVED")
    run("03_no_etf_policy_scope", *replay, "start", "--policy-scope", "etf",
        "--packet", ETF_02, "--packet-sha256", sha(ETF_02), expected_exit=2, reason="UNSUPPORTED_POLICY_SCOPE")
    run("03_refuses_mismatched_hash", *replay, "start", "--policy-scope", "value",
        "--packet", quote_path, "--packet-sha256", sha(ETF_02), expected_exit=2, reason="PACKET_SHA256_MISMATCH")
    formal = ("-m", "domains.historical_performance.admitted", "--state-dir", state)
    run("04_cannot_publish_observation", *formal, "publish", "--source-run-id", etf["receipt_id"],
        "--event-upper-seq", "0", "--experiment-id", etf["case_id"], "--policy-scope", "value",
        expected_exit=2, reason="ADMITTED_RUN_UNKNOWN")

    policy_catalog = PORTAL / "domains/user_config/research_packets.json"
    inputs[policy_catalog] = sha(policy_catalog)
    catalog = read(policy_catalog)["packets"]
    assert all(sha(path) not in catalog for path in (ETF_02, quote_path, MODEL / "sell_on_ex.json"))
    stock = read(MOM12)
    run_id = stock["history"]["run"]["source_run_id"]
    native_stock = run("03_stock_control_read", *replay, "read", "--run-id", run_id)
    assert native_stock["book"]["run_id"] == run_id
    assert native_stock["book"]["config"]["portal_policy"]["research_packet"]["packet_sha256"] in catalog
    cutoff = datetime.now(timezone.utc).isoformat()
    stock_view = run("04_stock_control_read", *formal, "read", "--source-run-id", run_id, "--decision-at", cutoff)
    assert stock["history"]["performance"]["report_id"] in json.dumps(stock_view)
    assert stock["history"]["performance"]["closing_nav"] in json.dumps(stock_view)

    for name, path, nav in (
        ("sept_call", PROJECT / LANES / "execution/wave17/moderator_canonical/spx.sqlite3", 793200),
        ("oct_put", PROJECT / LANES / "assets/wave8/moderator_canonical_series/oct_canonical.sqlite3", 3004000),
    ):
        inputs[path] = sha(path)
        args = [] if name == "sept_call" else ["--series", "spx-20231020-put"]
        option = run("03_spx_control_" + name, NATIVE / "historical_spx_research.py", "--db", path, *args, "read")
        assert option["events"][-1]["nav_cents"] == nav and option["formal_admission"] is False

    book = run("2021_03_04_frozen_accounting_control", __file__, "accounting", out, "create")
    reopen = run("2021_03_04_frozen_accounting_reopen", __file__, "accounting", out, "reopen")
    retry = run("2021_03_04_frozen_accounting_retry", __file__, "accounting", out, "create")
    assert book == reopen == retry
    assert db_manifest(out / "research_2021.sqlite3") == {"portfolio_events": 10, "portfolio_runs": 1}
    for key in ("book", "ledger", "report"):
        write(out / ("accounting_" + key + ".json"), book[key])
    # Preserve subprocess results without duplicating the exported full accounting files.
    for command in commands[-3:]:
        command["reply"] = {key: command["reply"][key] for key in ("run_id", "accrual", "pay")}
    assert all(sha(path) == digest for path, digest in inputs.items())
    assert mutable == {name: sha(state / name) for name in db_sources}
    assert before_state == {name: db_manifest(state / name) for name in db_sources}
    write(out / "verification.json", {
        "status": "ETF_SIMULATION_EVIDENCE_INCOMPLETE", "as_of": first, "02_receipt_id": etf["receipt_id"],
        "identity": instrument, "ETF_research_score": etf["research_score"],
        "execution_target": None, "execution_eligible": False, "authorized_capital": None,
        "historical_day_open": daily, "observed_underlying": quote_path.name,
        "missing": {
            "strategy_eligibility": "NO_APPROVED_POST_RECEIPT_ETF_UNIVERSE_OR_MEMBERSHIP",
            "formal_02_target": "NO_FORMAL_02_ETF_TARGET",
            "executable_quote": "NO_CONTEMPORANEOUS_EXECUTABLE_QUOTE",
            "risk_and_capital": "NO_EFFECTIVE_APPROVED_ETF_SIMULATION_POLICY_OR_ACCOUNT_CONTEXT",
            "fees": "NO_APPROVED_ETF_SIMULATION_COST_SCHEDULE",
            "execution_units": "NO_APPROVED_ORDER_LOT_PRECISION_OR_QUOTE_SIZE_UNIT",
        },
        "legacy_2021_model": {"report_id": book["report"]["report_id"], "nav": book["report"]["closing_nav"],
                              "fees": book["report"]["fees"], "actual_fills": False,
                              "accounting_only": True, "dividend_cash_paid_once": True},
        "stock_control": {"report_id": stock["history"]["performance"]["report_id"], "nav": "769.62"},
        "formal_events_added": 0, "formal_admissions_added": 0, "formal_reports_added": 0,
        "checked_formal_03_catalog": {"sha256": inputs[policy_catalog],
                                      "existing_experiments": sorted({row["experiment_id"] for row in catalog.values()})},
        "policy_db_and_portal_state_unchanged": before_state,
        "original_sha256_before_after": {str(path.relative_to(PROJECT)): digest for path, digest in inputs.items()},
        "probes": commands,
    })
    print(f"PASS_READ_ONLY_EVIDENCE_AND_REFUSALS: {len(commands)} subprocesses")
    print(out / "verification.json")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    subcommands = cli.add_subparsers(dest="action", required=True)
    main = subcommands.add_parser("audit")
    main.add_argument("out", type=Path)
    model = subcommands.add_parser("accounting")
    model.add_argument("out", type=Path)
    model.add_argument("mode", choices=("create", "reopen"))
    parsed = cli.parse_args()
    output = parsed.out.resolve()
    require(output.parent == HERE, "OUTPUT_MUST_BE_DIRECT_CHILD_OF_WAVE10")
    if parsed.action == "audit":
        audit(output)
    else:
        print(json.dumps(model_replay(parsed.mode, output), ensure_ascii=False))
