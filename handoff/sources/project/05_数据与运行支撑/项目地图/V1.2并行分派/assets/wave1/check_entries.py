"""Compare official entries with asset research ledgers and verify a local 04 projection."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
import json
import re
import select
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler

import pyarrow.parquet as pq

from replay import HERE, PROJECT, LANES, RESEARCH, EXECUTION, PHYSICAL, check, read, sha, write

PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(PROJECT / EXECUTION), str(PROJECT / LANES / "portal"),
                str(PROJECT / LANES / "selection"), str(PORTAL)]

import historical_portfolio as engine
import selection
from domains.historical_performance import page
from history import PortalHistory
from performance import BASIS, SCHEMA, build_report, document

ETF = "SHARADAR:118691"
WAVE2 = PROJECT / RESEARCH / "wave2/run"
HTTP = build_opener(ProxyHandler({}))


def now():
    return datetime.now(timezone.utc).isoformat()


def scale(value, places):
    return Decimal(value).scaleb(-places)


def refusal(function, reason):
    try:
        function()
    except ValueError as error:
        check(str(error) == reason, f"UNEXPECTED_REFUSAL {error}")
        return reason
    raise RuntimeError(f"EXPECTED_REFUSAL_MISSING {reason}")


def score_scope():
    contract, _, _, batches, _ = selection.load_source()
    eligible, scores = (contract["inputs"][key] for key in ("eligibility", "scores"))
    eligible_count = pq.read_table(eligible["path"], columns=["security_id"],
                                   filters=[("security_id", "=", ETF), ("eligible", "=", True)]).num_rows
    score_count = pq.read_table(scores["path"], columns=["security_id"],
                                 filters=[("security_id", "=", ETF)]).num_rows
    check(eligible_count == score_count == 0, "ETF_APPEARS_IN_BOUND_STOCK_UNIVERSE")
    manifests = selection.read_json(selection.EXPORT / "manifest.json")["batches"]
    versions = {selection.read_json(selection.EXPORT / "batches" / item["factor_id"] / item["period_id"] /
                                    "metadata.json")["universe_version"] for item in manifests}
    check(versions == {"conditional_native_Nasdaq_common_v2_via_v2.1"}, "UNEXPECTED_UNIVERSE")
    return {"manifest_sha256": selection.PRODUCER_SHA, "contract_sha256": sha(selection.CONTRACT),
            "universe": sorted(versions), "eligible_ref": eligible["sha256"], "score_ref": scores["sha256"],
            "batches": len(batches), "spy_etf_eligible_rows": eligible_count, "spy_etf_score_rows": score_count,
            "option_identity_pattern": selection.SECURITY_ID.pattern}


def point(event, cash, at, available, *positions):
    return {"as_of": at, "available_at": available, "event_upper_seq": event["event_seq"], "cash": str(cash),
            "fees_to_date": "0", "positions": list(positions)}


def leg(instrument, quantity, price, at, available, ref, kind):
    return {"instrument_id": instrument, "quantity": str(quantity), "projection_kind": kind,
            "mark": {"price": str(price), "as_of": at, "available_at": available, "ref": ref}}


def etf_points(book, packet, available):
    seed, buy, accrued, sold, paid = book["events"]
    bought, sold_at = (event["event_at_utc"] for event in (buy, sold))
    pay_cut = next(mark["session_close_at"] for mark in packet["opening_references"]
                   if mark["session_date"] == paid["business_date"])
    purchase, sale = (Fraction(event["detail"]["reference_price_usd"]) for event in (buy, sold))
    action = packet["corporate_actions"][0]
    entitlement = Fraction(action["cash_per_share_usd"]) * 234
    check(purchase * 234 == Fraction(-buy["cash_delta_cents"], 100)
          and sale * 234 == Fraction(sold["cash_delta_cents"], 100)
          and accrued["cash_delta_cents"] == 0
          and Fraction(sold["receivable_micros"], 1_000_000) == entitlement
          and buy["position_shares"] == 234 and sold["position_shares"] == paid["position_shares"] == 0,
          "ETF_ECONOMIC_RECONCILIATION_FAILED")
    check(Fraction(paid["available_cash_cents"], 100) == 100000 - 234 * (purchase - sale) + Fraction("321.95")
          and paid["detail"]["rounding_delta_micros"] == -4750, "ETF_PAY_ARITHMETIC")
    def cash(event):
        return scale(event["available_cash_cents"], 2)

    return [
        point(seed, cash(seed), seed["business_date"] + "T13:30:00Z", available),
        point(buy, cash(buy), bought, available,
              leg(ETF, 234, buy["detail"]["reference_price_usd"], bought, available,
                  buy["detail"]["reference_sha256"], "etf_shares")),
        point(sold, cash(sold), sold_at, available,
              leg("receivable:" + action["event_id"], 1, scale(sold["receivable_micros"], 6), sold_at,
                  available, accrued["ledger_id"], "gross_dividend_receivable")),
        point(paid, cash(paid), pay_cut, available),
    ]


def spx_points(book, available):
    seed, opening, mark, expiry, paid = book["events"]
    quote = book["terms"]["quote"]
    terms = book["terms"]
    multiplier = terms["premium_multiplier_usd"]
    ref = terms["cash_settlement_reference"]
    ask, bid = (Fraction(quote[key]) for key in ("ask", "bid"))
    exercise = (Fraction(ref["value"]) - Fraction(terms["strike"])) * multiplier
    check(multiplier == 100 and opening["contracts_open"] == mark["contracts_open"] == 1
          and opening["cash_delta_cents"] == -ask * multiplier * 100
          and mark["option_mark_cents"] == (ask + bid) / 2 * multiplier * 100
          and expiry["settlement_receivable_cents"] == paid["cash_delta_cents"] == exercise * 100
          and paid["settlement_receivable_cents"] == 0 and paid["nav_cents"] == 793200, "SPX_ARITHMETIC")
    # Date-only events are projected to a New York end-of-day cut, not a feed or cash timestamp.
    quote_at = quote["observed_at_utc"]
    expire_cut = expiry["business_date"] + "T20:00:00Z"
    value_cut = paid["business_date"] + "T20:00:00Z"
    def cash(event):
        return scale(event["available_cash_cents"], 2)

    return [
        point(seed, cash(seed), seed["business_date"] + "T13:30:00Z", available),
        point(mark, cash(mark), quote_at, available,
              leg(terms["instrument_id"], 1, scale(mark["option_mark_cents"], 2), quote_at, available,
                  mark["detail"]["valuation_source_hash"], "one_option_contract")),
        point(expiry, cash(expiry), expire_cut, available,
              leg("receivable:" + terms["instrument_id"], 1, scale(expiry["settlement_receivable_cents"], 2),
                  expire_cut, available, expiry["ledger_id"], "cash_settlement_receivable")),
        point(paid, cash(paid), value_cut, available),
    ]


def verify_04(out, etf, etf_book, spx_book):
    available = now()
    result = {}
    for key, source, valuations, expected in (
        ("etf", etf_book, etf_points(etf_book, etf, available),
         ["100000.00", "100000.00", "99250.23", "99250.23"]),
        ("spx", spx_book, spx_points(spx_book, available),
         ["10000.00", "9975.00", "7932.00", "7932.00"]),
    ):
        last = source["events"][-1]
        ledger = {"schema": SCHEMA, "publisher": "03", "currency": "USD", "return_basis": BASIS,
                  "cash_flow_policy": "no_external_cash_flows", "scope": "isolated_asset_history_acceptance",
                  "account_id": "asset-acceptance-" + key, "cost_policy": "zero_commission_modeled_sidecar",
                  "valuation_basis": "bounded_historical_research_checkpoints",
                  "execution_assumptions": {"adapter": "isolated_read_only_projection",
                     "date_only_events": "20:00Z New York reference cut at these summer dates",
                     "known_to_project_at": available, "actual_fills": False, "actual_cash_posting": False,
                     "receivable_representation": "separate valuation leg, excluded from available cash",
                     "fees": "zero venue and broker fees assumed; SPX spread reflected in midpoint mark"},
                  "source_ledger_id": last["ledger_id"], "source_ledger_sha256": document(source)[1],
                  "valuations": valuations}
        report = build_report(ledger)
        check([row["nav"] for row in report["valuations"]] == expected
              and report["closing_nav"] == expected[-1] and report["fees"] == "0.00"
              and {row["status"] for row in report["benchmarks"].values()} == {"missing"}, "04_RESULT_MISMATCH")
        write(out / f"{key}_04_input.json", ledger)
        write(out / f"{key}_04_report.json", report)
        check(build_report(read(out / f"{key}_04_input.json")) == report, "04_REPORT_CHANGED_ON_READBACK")

        benchmarks = [dict(row, kind=kind) for kind, row in report["benchmarks"].items()]
        render = page.report_cards({"report": {**report, "benchmarks": benchmarks}, "strategy_split": []})
        check(report["closing_nav"] + " USD" in render and report["report_id"] in render
              and report["source_ledger_id"] in render, "PORTAL_RENDERER_DID_NOT_CONSUME_04")
        (out / f"{key}_portal_report_fragment.html").write_text(
            '<meta charset="utf-8"><p>独立历史研究预览。正式 Portal 尚未登记。</p>' + render)
        history = PortalHistory(out / "sidecar_history_probe.sqlite3")
        account = ledger["account_id"]
        history.save_draft(key + "-draft", {"account_id": account, "strategy_id": "asset-probe",
              "currency": "USD", "budget": expected[0], "max_positions": 2, "max_order_qty": "234"})
        history.activate(key + "-config", key + "-draft")
        run_id = "history-" + last["ledger_id"]
        history.start_run(run_id, account, "asset-probe", history.now(), source_run_id=last["ledger_id"],
                          historical_replay=True)
        # The second call isolates source schema rejection from the research scope check.
        reasons = [refusal(lambda: history.publish(run_id, sample, source), "HISTORICAL_REPLAY_SOURCE_MISMATCH")
                   for sample in (ledger, {**ledger, "scope": engine.SCOPE})]
        check(history.feedback(run_id, history.now()) is None, "REJECTED_SOURCE_LEAKED_PORTAL_FEEDBACK")
        result[key] = {"report_id": report["report_id"], "closing_nav": report["closing_nav"],
                       "net_return_pct": report["net_return_pct"], "fees": report["fees"],
                       "drawdown_pct": report["max_drawdown_pct"], "portal_publisher_rejected": reasons}
    return result


def native_engine(out, packet, physical, index):
    quotes = {row["session_date"]: row for row in packet["opening_references"]}
    buy, sell = (quotes[day] for day in ("2021-06-17", "2021-06-18"))
    opening, closing = (item["session_open_at"] for item in (buy, sell))
    binding = packet["input_bindings"]["normalized_quotes"]["sha256"]
    evidence_sha = sha(WAVE2 / "etf_for_03.json")
    config = {"scope": engine.SCOPE, "currency": "USD", "account_id": "isolated-engine-probe",
              "strategy_id": "isolated:etf:CASH_TEST", "starting_cash": "100000.00", "effective_at": "2021-06-16T20:00:00Z",
              "matching": "modeled_complete_fill_at_observed_open", "price_basis": "vendor_split_normalized",
              "fee_bps": 10, "max_positions": 1}

    def probe(instrument, open_price, close_price, *, decision="2021-06-16T20:00:01Z"):
        target = {"schema_version": "V1.2.02.historical_target.v1", "scope": engine.SCOPE, "publisher": "02",
                  "strategy_id": config["strategy_id"], "currency": "USD", "target_kind": "PORTFOLIO_WEIGHTS",
                  "decision_at": decision, "earliest_execution_at": opening, "expires_at": buy["session_close_at"],
                  "positions": [{"target_weight": "1", "security_id": instrument}], "cash_weight": "0",
                  "bindings": {"use": "isolated_contract_probe_no_02_release"}}
        begin, end = {instrument: open_price}, {instrument: close_price}
        period = {"target": {"status": "TARGET", "target_id": engine.hash_body(target), "target": target},
                  "open_at": opening, "close_at": closing, "open_prices": begin, "close_prices": end,
                  "cash_per_unit": {instrument: packet["corporate_actions"][0]["cash_per_share_usd"]},
                  "open_ref": engine.hash_body([binding, opening, begin]),
                  "close_ref": engine.hash_body([binding, closing, end, evidence_sha])}
        return {"config": config, "periods": [period], "source_bindings": {"sha256": binding},
                "research_report_sha256": evidence_sha}

    prices = (buy["observed_open_price"], sell["observed_open_price"])
    etf_probe = probe(ETF, *prices)
    book_path = out / "03_engine_probe.sqlite3"
    book = engine.persist(book_path, etf_probe)
    check(engine.load_book(book_path, book["run_id"]) == engine.persist(book_path, etf_probe) == book,
          "03_ENGINE_REPLAY_CHANGED")
    _, trade, settle, close = book["events"]
    for item in (trade["fills"][0], close["fills"][0]):
        fee = (Decimal(item["notional"]) / 1000).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        check(Decimal(item["fee"]) == fee, "03_NOTIONAL_FEE_MISMATCH")
    check(settle["as_of"] == closing and Decimal(settle["cash_distributions"][ETF]) > 0
          and Decimal(settle["cash"]) - Decimal(trade["cash"]) == Decimal(settle["cash_distributions"][ETF])
          and "receivable" not in settle, "03_ENGINE_PAYMENT_MODEL_CHANGED")
    rejected = {"decision_at_open": refusal(lambda: engine.persist(book_path, probe(ETF, *prices, decision=opening)),
                                           "HISTORICAL_TARGET_CLOCK_MISMATCH")}
    for key, terms in (("spy", physical), ("spx", index)):
        # Quote values are used only to test the target ID gate, before any simulated fill.
        candidate = probe(terms["instrument_id"], terms["quote"]["ask"], terms["quote"]["bid"])
        rejected[key] = refusal(lambda: engine.persist(book_path, candidate), "HISTORICAL_TARGET_WEIGHT_INVALID")
    with sqlite3.connect(book_path.as_uri() + "?mode=ro", uri=True) as db:
        check(db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (1,)
              and db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (4,), "03_REJECTED_PACKET_LEFT_EVENTS")
    write(out / "03_engine_probe_packet.json", etf_probe)
    write(out / "03_engine_probe_book.json", book)
    return {"run_id": book["run_id"], "hypothetical_fees": close["fees_to_date"],
            "cash_credit_at": closing, "issuer_pay_date": packet["corporate_actions"][0]["us_pay_date"],
            "native_cash_credit": settle["cash_distributions"][ETF], "rejected": rejected}


def portal_entries(out, candidates, identifiers):
    state = out / "portal_state"
    seen = []
    command = [sys.executable, "-B", str(PORTAL / "serve.py"), "--port", "0", "--state-dir", str(state)]
    probes = {"catalog": "/api/research-history", "known_stock_strategy": "/api/research-history/mom12m",
              "spy_etf": "/api/research-history/spy", "cboe_spx": "/api/research-history/spx",
              "cboe_spy": "/api/research-history/spy-option", "asset_window": "/api/research-history?window=assets-wave1"}
    probes.update({key + "_admitted": "/api/admitted-research-history/" + value
                   for key, value in identifiers.items()})
    for launch in range(2):
        with (out / f"portal_server_{launch}.log").open("w") as log:
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=log, text=True, cwd=PORTAL) as process:
                try:
                    check(select.select([process.stdout], [], [], 10)[0], "PORTAL_START_TIMEOUT")
                    listening = process.stdout.readline().strip().removeprefix("Investment OS: ")
                    parsed = urlsplit(listening)
                    check(parsed.hostname == "127.0.0.1" and parsed.port, "PORTAL_DID_NOT_BIND_LOOPBACK")
                    excerpts = {}
                    for key, path in probes.items():
                        try:
                            with HTTP.open(f"http://127.0.0.1:{parsed.port}" + path, timeout=15) as response:
                                status, value = response.status, read_response(response)
                        except HTTPError as error:
                            status, value = error.code, read_response(error)
                        if key == "known_stock_strategy":
                            check(status == 200 and value["report"]["closing_nav"] == "769.62", "STOCK_CONTROL_FAILED")
                            benchmark = next(row for row in value["report"]["benchmarks"] if row["kind"] == "market")
                            check(benchmark["benchmark_id"] == "SPY_research_buy_and_hold"
                                  and benchmark["status"] == "comparable", "SPY_BENCHMARK_CONTROL_FAILED")
                            value = {"closing_nav": value["report"]["closing_nav"],
                                     "report_id": value["report"]["report_id"], "run_id": value["run_id"],
                                     "market_benchmark": benchmark}
                        excerpts[key] = {"status": status, "body": value}
                    seen.append(excerpts)
                finally:
                    process.terminate()
                    process.wait(timeout=10)
    check(seen[0] == seen[1], "PORTAL_CHANGED_AFTER_PROCESS_RESTART")
    check(seen[0]["catalog"]["status"] == 200 and all(row["status"] == 404
          for key, row in seen[0].items() if key not in {"catalog", "known_stock_strategy"}), "PORTAL_ASSET_STATUS_CHANGED")
    admissions = {}
    for key, candidate in candidates.items():
        args = [sys.executable, "-B", "-m", "domains.user_config.replay", "--policy-db",
                str(state / "policies.sqlite3"), "start", "--policy-scope", "value",
                "--packet", str(candidate), "--packet-sha256", sha(candidate)]
        run = subprocess.run(args, cwd=PORTAL, capture_output=True, text=True, timeout=20)
        value = json.loads(run.stdout)
        check(run.returncode == 2 and value["reason"] == "HISTORICAL_PACKET_NOT_APPROVED",
              f"PORTAL_ADMISSION_RESULT_CHANGED {run.stdout} {run.stderr}")
        admissions[key] = {"argv": args, "exit_code": run.returncode, "reply": value}
    with sqlite3.connect((state / "policies.sqlite3").as_uri() + "?mode=ro", uri=True) as db:
        for table in ("portfolio_runs", "portfolio_events", "replay_admissions"):
            if db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone():
                check(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,), "PORTAL_REJECTED_WRITE")
    return {"server_argv": command, "starts": 2, "http": seen[0], "admission_cli": admissions}


def read_response(response):
    with response:
        return json.load(response)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    check(re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    run = HERE / args.run_name
    read(run / "replay_receipt.json")
    out = run / "entries"
    out.mkdir()
    w3 = run / RESEARCH / "wave3/acceptance"
    w4 = run / RESEARCH / "wave4/acceptance"
    etf = read(WAVE2 / "etf_for_03.json")
    etf_book, spx, spy = (read(path) for path in (w3 / "reopen_after_pay.json",
                                                w4 / "spx_post_retry_readback.json",
                                                w4 / "spy_pending_after_reopen.json"))
    physical = read(run / "spy_physical_history.json")["latest"]["state"]
    check(spy["events"][-1]["nav_cents"] is None and physical["nav_cents"] is None
          and physical["unresolved_contracts"] == 1, "SPY_FINAL_NAV_MUST_STAY_UNKNOWN")
    native = native_engine(out, etf, spy["terms"], spx["terms"])
    result = {"02": score_scope(), "03": native, "04": verify_04(out, etf, etf_book, spx),
              "spy_physical": {"status": physical["status"], "closing_nav": None, "report_id": None,
                               "source_expiry_ledger_id": spy["events"][-1]["ledger_id"]}}
    result["portal"] = portal_entries(out, {"etf": WAVE2 / "etf_for_03.json",
                                           "etf_03_compatible_probe": out / "03_engine_probe_packet.json",
                                           "spx_and_spy": w4 / "evidence.json"},
                                      {"etf": etf_book["ledger_id"], "spx": spx["events"][-1]["ledger_id"],
                                       "spy": spy["events"][-1]["ledger_id"]})
    observed_code = [PROJECT / EXECUTION / "historical_portfolio.py", selection.HERE / "selection.py",
                     PROJECT / LANES / "portal/performance.py", PROJECT / LANES / "portal/history.py",
                     PORTAL / "serve.py", PORTAL / "domains/historical_performance/data.py",
                     PORTAL / "domains/historical_performance/page.py",
                     PORTAL / "domains/historical_performance/admitted.py",
                     PORTAL / "domains/user_config/replay.py", PORTAL / "domains/user_config/research_packets.json",
                     PROJECT / PHYSICAL / "physical_expiry.py"]
    result["code_and_catalog_sha256"] = {str(path.relative_to(PROJECT)): sha(path) for path in observed_code}
    write(out / "receipt.json", result)


if __name__ == "__main__":
    main()
