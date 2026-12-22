"""Audit the existing SPY historical admission boundary with canonical readers."""
from argparse import ArgumentParser
from contextlib import closing
import csv
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from hashlib import file_digest
from io import StringIO
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
MAP = HERE.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
ENGINE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
ASSETS = HERE.parent
SOURCE = LANES / "research/wave2/run/etf_for_03.json"
PRIOR = ASSETS / "wave2/moderator_canonical_dividend"
SYMBOL, PERMATICKER = "SPY", "118691"
ETF = f"SHARADAR:{PERMATICKER}"

sys.path[:0] = [str(PORTAL), str(ENGINE), str(LANES / "selection")]
import selection
from domains.user_config import replay
from domains.user_config.store import SimulationPolicies


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def source_pointer(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha(path)}


def measure_sources():
    packet = read(SOURCE)
    assert packet["can_create_execution_target"] is False
    identity, quotes, actions, notice = (packet["input_bindings"][field] for field in
                                        ("normalized_identity", "normalized_quotes", "normalized_actions", "issuer_notice"))
    for binding in (identity, quotes, actions, notice):
        path = PROJECT / binding["path"]
        assert sha(path) == binding["sha256"] and path.stat().st_size == binding["bytes"]
    columns = ["ticker", "permaticker", "table", "exchange", "category", "currency", "cusips", "figi"]
    master, = pq.read_table(identity["path"], columns=columns, filters=[("permaticker", "=", PERMATICKER)]).to_pylist()
    assert (master["ticker"], master["permaticker"], master["table"], master["category"],
            master["exchange"], master["currency"]) == (SYMBOL, PERMATICKER, "funds", "ETF", "NYSEARCA", "USD")
    assert packet["instrument"]["instrument_id"] == ETF and packet["instrument"]["isin"] == "US78462F1030"
    references = packet["opening_references"]
    days = [row["session_date"] for row in references]
    market = pq.read_table(quotes["path"], columns=["date", "open", "closeunadj", "closeadj"],
                           filters=[("ticker", "=", SYMBOL), ("date", "in", days)]).to_pylist()
    grid = {row["date"]: row for row in market}
    assert len(grid) == len(market) == len(set(days)) == 8
    for row in references:
        observed = grid[row["session_date"]]
        assert row["price_basis"] == "vendor_split_normalized" and row["checked_close_factor"] == "1"
        assert (Decimal(observed["open"]), Decimal(observed["closeunadj"]), Decimal(observed["closeadj"])) == tuple(
            Decimal(row[key]) for key in ("observed_open_price", "raw_close_price", "total_return_adjusted_close"))
        local = datetime.fromisoformat(row["session_open_at"]).astimezone(ZoneInfo("America/New_York"))
        assert local.date().isoformat() == row["session_date"] and local.strftime("%H:%M") == "09:30"
        assert all(row[key] is None for key in ("observed_at_exchange", "opening_executable_size",
                                                "source_first_available_at"))
    event, = packet["corporate_actions"]
    assert (event["ex_date"], event["us_pay_date"], event["cash_per_share_usd"]) == (
        "2021-06-18", "2021-07-30", "1.375875")
    assert event["actual_cash_posting_at"] is event["first_public_at"] is None
    return packet, {
        "identity": master, "data_scope": packet["scope"], "can_create_execution_target": False,
        "opening_rows_matched_to_sharadar": len(references), "cash_distribution": event,
        "price_source_first_available_at": None, "exchange_observation_and_size_known": False,
        "licensed_sources": {key: packet["input_bindings"][key] for key in
            ("normalized_quotes", "normalized_identity", "normalized_actions", "issuer_notice")},
    }


def audit_02(fixture):
    contract, _, _, batches, schedule = selection.load_source()
    elig, scores = (contract["inputs"][key] for key in ("eligibility", "scores"))
    eligible_table = pq.read_table(elig["path"], columns=["score_month", "eligible"],
                                   filters=[("security_id", "=", ETF)])
    score_table = pq.read_table(scores["path"], columns=["period_id", "factor_id"],
                                filters=[("security_id", "=", ETF)])
    assert eligible_table.num_rows == score_table.num_rows == 0
    first_study_path = PROJECT / "因子研究与量化选股/中控/首轮实验已授权配置_v1.json"
    decision_path = PROJECT / "因子研究与量化选股/中控/Sharadar首批研究用途独立裁定_v2_1.json"
    approved = read(first_study_path)["scope"]
    rights = read(decision_path)
    assert approved["exchange"] == "Nasdaq" and approved["historical_common_equity"] and "ETF" in approved["exclude"]
    assert "historical Nasdaq common stock" in rights["scope"]["membership"]
    real_targets = []
    for receipt, candidate in selection.build_candidates():
        name = f"{receipt['factor_id']}-{receipt['period_id']}.json"
        original_path = selection.HERE / "moderator_score_reproduction" / name
        assert candidate == read(original_path)
        target = candidate["target"]
        assert ETF not in {row["security_id"] for row in target["positions"]}
        real_targets.append({**source_pointer(original_path), "target_id": candidate["target_id"],
                             "factor_id": receipt["factor_id"], "period_id": receipt["period_id"],
                             "eligible_total": receipt["eligible_total"], "valid_scores": receipt["valid_score_count"],
                             "decision_at": receipt["decision_at"], "first_open": receipt["earliest_execution_at"]})
    assert len(real_targets) == 6

    # Negative only: change the identity in one test row, leaving its score outside any output.
    factor, period = "Mom12m", "202105"
    ref = batches[factor, period]
    directory = selection.EXPORT / "batches" / factor / period
    metadata = json.loads(selection.checked_bytes(ref["metadata"], directory / "metadata.json"))
    raw = selection.checked_bytes(metadata["files"]["scores.csv"], directory / "scores.csv")
    assert selection.instant(metadata["signal_available_at"]) == schedule[factor, period]
    prior_pool = pq.read_table(elig["path"], columns=["security_id"],
                               filters=[("score_month", "=", int(period)), ("eligible", "=", True)])
    ids = set(prior_pool["security_id"].to_pylist())
    row = next(csv.DictReader(StringIO(raw.decode())))
    assert row["security_id"] in ids and ETF not in ids
    row["security_id"] = ETF
    text = StringIO()
    writer = csv.DictWriter(text, fieldnames=selection.SCORE_COLUMNS)
    writer.writeheader()
    writer.writerow(row)
    try:
        selection.parse_scores(text.getvalue().encode(), ids, metadata, historical_percentile=True)
    except selection.Rejected as exc:
        reason = str(exc)
        assert reason == "INELIGIBLE_OR_UNKNOWN_SECURITY"
    else:
        raise AssertionError("ETF_ACCEPTED_IN_STOCK_POOL")

    schema_path = selection.HERE / "target.schema.json"
    validator = Draft202012Validator(read(schema_path))
    for candidate in real_targets:
        validator.validate(read(PROJECT / candidate["path"]))
    fixture_schema_errors = [{"path": ".".join(map(str, err.path)), "constraint": err.validator, "message": err.message}
                             for err in validator.iter_errors(fixture["periods"][1]["target"])]
    assert fixture_schema_errors
    return {
        "status": "NO_MATCHING_ETF_SCORE_OR_TARGET",
        "binding": {"formal_contract": source_pointer(selection.CONTRACT), "eligible_snapshot": elig,
                    "scores_snapshot": scores, "score_manifest_sha256": selection.PRODUCER_SHA,
                    "target_schema": source_pointer(schema_path), "first_study_authorization": source_pointer(first_study_path),
                    "source_usage_decision": source_pointer(decision_path), "original_study_scope": approved,
                    "internal_source_use_record": rights["data_rights"]},
        "score_batches": len(batches), "spy_frozen_universe_rows": eligible_table.num_rows,
        "spy_frozen_score_rows": score_table.num_rows, "stock_targets_reproduced": real_targets,
        "etf_stock_intake_probe": {"reason": reason, "batch_id": metadata["batch_id"], "negative_test_only": True},
        "old_etf_fixture_schema_violations": fixture_schema_errors,
    }


def replay_03(out, pkt, fixture):
    prior_receipt = read(PRIOR / "receipt.json")
    prior_book = read(PRIOR / "sell_on_ex_book.json")
    expected_open = {row["session_open_at"]: row for row in pkt["opening_references"]}
    action, = fixture["dividend_events"]
    original_action, = pkt["corporate_actions"]
    assert fixture["config"]["asset_class"] == "ETF" and action["security_id"] == ETF
    assert action["event_id"] == original_action["event_id"] and action["cash_per_unit"] == original_action["cash_per_share_usd"]
    assert action["evidence_sha256"] == pkt["input_bindings"]["issuer_notice"]["sha256"]
    for period in fixture["periods"]:
        reference = expected_open[period["open_at"]]
        assert all(Decimal(price) == Decimal(reference["observed_open_price"]) for price in period["open_prices"].values())
    native = replay.engine
    database = out / "research_only.sqlite3"
    book = native.persist(database, fixture)
    assert book == prior_book == native.load_book(database, book["run_id"]) == native.persist(database, fixture)
    events = book["events"]
    accrue, pay = [e for e in events if e.get("dividend_postings")]
    earned, received = (row["dividend_postings"][0] for row in (accrue, pay))
    due = Decimal(earned["entitlement_units"]) * Decimal(action["cash_per_unit"])
    cash_credit = due.quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
    previous = lambda event: events[event["event_upper_seq"] - 1]
    assert (earned["stage"], received["stage"], accrue["as_of"], pay["as_of"]) == (
        "accrue", "pay", action["ex_at"], action["pay_at"])
    assert Decimal(accrue["cash"]) == Decimal(previous(accrue)["cash"])
    assert Decimal(accrue["cash_receivables_total"]) == due and Decimal(pay["cash_receivables_total"]) == 0
    assert Decimal(pay["cash"]) - Decimal(previous(pay)["cash"]) == Decimal(received["cash_credit"]) == cash_credit
    assert len([e for e in events if e.get("dividend_postings", [{}])[0].get("stage") == "pay"]) == 1
    assert prior_receipt["results"]["sell_on_ex"]["run_id"] == book["run_id"]
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (1,)
        assert db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone() == (len(events),)
    write(out / "research_book.json", book)
    return {"run_id": book["run_id"], "final_event_seq": events[-1]["event_upper_seq"], "events": len(events),
            "evidence_scope": "native_03_replay_of_unchanged_existing_research_fixture",
            "decision_at_was_real": False, "as_of_ex": accrue["as_of"], "cash_increase_ex": "0.00",
            "date_modeled_payment": pay["as_of"], "receivable_usd": str(due), "credited_usd": str(cash_credit),
            "closing_nav_usd": events[-1]["nav_exact"], "fee_usd": events[-1]["fees_to_date"],
            "formal_policy_admission": False}


def formal_gate(out, replay_receipt):
    policy_db = out / "policies.sqlite3"
    SimulationPolicies(policy_db).initialize()
    before = sha(policy_db)
    catalog = read(replay.CATALOG)
    assert sha(replay.CATALOG) == replay.CATALOG_SHA256
    fixture = PRIOR / "sell_on_ex.json"
    assert sha(fixture) not in catalog["packets"] and sha(SOURCE) not in catalog["packets"]
    stock_clean = []
    for digest, row in catalog["packets"].items():
        packet_file = PROJECT / row["packet"]["path"]
        packet, record = replay.approved_packet(packet_file, digest, row["policy_scopes"][0])
        assert record["source_run_id"] == row["source_run_id"]
        target_ids = [p["target"]["target_id"] for p in packet["periods"]]
        assets = [item["security_id"] for p in packet["periods"] for item in p["target"]["target"]["positions"]]
        assert ETF not in assets
        stock_clean.append({"experiment_id": row["experiment_id"], "packet_sha256": digest,
                            "targets": target_ids, "contains_spy_etf": False})

    def call(module, args, expected):
        argv = [sys.executable, "-B", "-m", module, *map(str, args)]
        process = subprocess.run(argv, cwd=PORTAL, capture_output=True, text=True, timeout=20)
        result = json.loads(process.stdout)
        assert process.returncode == 2 and result["reason"] == expected, (result, process.stderr)
        return {"argv": argv, "exit_code": process.returncode, "result": result}

    def start(path, digest, expected):
        return call("domains.user_config.replay", ["--policy-db", policy_db, "start", "--policy-scope",
                    "value", "--packet", path, "--packet-sha256", digest], expected)

    commands = {
        "licensed_price_packet_exact_digest": start(SOURCE, sha(SOURCE), "HISTORICAL_PACKET_NOT_APPROVED"),
        "native_replay_packet_exact_digest": start(fixture, sha(fixture), "HISTORICAL_PACKET_NOT_APPROVED"),
        "native_package_with_stock_digest": start(fixture, stock_clean[0]["packet_sha256"], "PACKET_SHA256_MISMATCH"),
        "formal_04_publication_of_isolated_run": call("domains.historical_performance.admitted",
            ["--state-dir", out, "publish", "--source-run-id", replay_receipt["run_id"], "--event-upper-seq",
             replay_receipt["final_event_seq"], "--experiment-id", read(fixture)["config"]["strategy_id"],
             "--policy-scope", "value"], "ADMITTED_RUN_UNKNOWN"),
    }
    assert sha(policy_db) == before
    assert not (out / "admitted_history.sqlite3").exists()
    with closing(sqlite3.connect(policy_db.as_uri() + "?mode=ro", uri=True)) as db:
        names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert {"portfolio_runs", "portfolio_events", "replay_admissions"}.isdisjoint(names)
    return {"catalog_sha256": replay.CATALOG_SHA256, "approved": stock_clean, "commands": commands,
            "policy_db_sha256_before_and_after": before, "accepted_new_assets": 0, "formal_reports_committed": 0}


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    assert re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name)
    out = HERE / args.run_name
    out.mkdir()
    prices, market = measure_sources()
    fixture = read(PRIOR / "sell_on_ex.json")
    audit = audit_02(fixture)
    observed = replay_03(out, prices, fixture)
    gate = formal_gate(out, observed)
    write(out / "verification.json", {"status": "HELD_NO_ETF_02_LINEAGE", "checked_at_melbourne":
           datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(timespec="seconds"),
           "05_market": market, "02_historical": audit, "03_bounded_replay": observed, "formal_gate": gate,
           "source_anchor": {str(path.relative_to(PROJECT)): sha(path) for path in (
              SOURCE, PRIOR / "sell_on_ex.json", PRIOR / "sell_on_ex_book.json", ENGINE / "historical_portfolio.py",
              Path(replay.__file__), replay.CATALOG)}})
    print("SPY identity, native readback, six stock targets and four formal refusals verified.")


if __name__ == "__main__":
    main()
