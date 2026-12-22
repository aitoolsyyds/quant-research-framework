"""Bind SPY observations to a single decision cut and exercise the original 02–04 gates."""
from argparse import ArgumentParser
from contextlib import closing
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import file_digest
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent
SOURCE_SCORE = LANES / "assets/wave4"
MARKET = LANES / "assets/wave11/spy_timed_record.json"
CONFIG = SOURCE_SCORE / "etf_research_config.json"
PIN_MARKET = "1ad45d5e4ecd9395074367910cba43157156815aa859f6e155a1c4d3058d0942"
PIN_CONFIG = "ad1210c2e28f08e56c405f1c598eab5074d5b427d5628839fae043892cc0a296"
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
CONTROL = LANES.parent / "V1.2中控联调"
STOCK = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
PERIOD = "202307"
DAY = "2023-08-22"
CUT = f"{DAY}T13:29:29.500000000Z"
ETF = "SHARADAR:118691"


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def instant(value):
    return datetime.fromisoformat(value)


def raw_spy_rows(path, dates):
    with ZipFile(path) as archive:
        with archive.open("funds.csv") as raw:
            header = next(raw).decode()
            matched = [line.decode() for line in raw
                       if line.startswith(b"SPY,") and line[4:14].decode() in dates]
    return list(csv.DictReader(io.StringIO(header + "".join(matched), newline="")))


def derive(out):
    import pandas as pd
    import pyarrow.parquet as pq

    sys.path.insert(0, str(SOURCE_SCORE))
    from score_spy import verify_sources, vintage_probe, schedules
    from importlib.util import module_from_spec, spec_from_file_location

    assert sha(CONFIG) == PIN_CONFIG and sha(MARKET) == PIN_MARKET
    config = read(CONFIG)
    paths, permission, definition = verify_sources(config)
    inputs = dict(config["sources"])
    vintage = vintage_probe(paths)
    manifest = {item["table"]: item for item in read(paths["download_manifest"])["tables"]}
    receipts = {}
    for table in ("funds", "actions", "tickers"):
        row = manifest[table]
        raw_path = paths["download_manifest"].parent / "raw" / f"{table}.zip"
        audit = read(paths["download_manifest"].parent / "clean" / f"{table}.audit.json")
        assert row["status"] == "DOWNLOADED" and sha(raw_path) == row["sha256"] == audit["source_sha256"]
        assert raw_path.stat().st_size == row["bytes"]
        field = "normalized_" + table
        assert inputs[field]["sha256"] == audit["parquet_sha256"]
        receipts[table] = {"received_at": row["completed_at"], "raw_sha256": row["sha256"],
                           "normalized_sha256": audit["parquet_sha256"], "path": str(raw_path.relative_to(PROJECT))}
    assert all(instant(row["received_at"]) > instant(CUT) for row in receipts.values())
    assert not vintage["historical_timestamp_columns"]

    identity, = pq.read_table(paths["normalized_tickers"], filters=[("ticker", "=", "SPY"),
                         ("permaticker", "=", "118691"), ("table", "=", "funds")]).to_pylist()
    market = read(MARKET)
    binding = market["separate_etf_identity"]
    assert (identity["category"], identity["exchange"], identity["currency"], identity["cusips"],
            identity["figi"]) == ("ETF", "NYSEARCA", "USD", "78462F103", "BBG000BDTBL9")
    assert identity["firstpricedate"] < DAY < identity["lastpricedate"]
    assert binding["instrument_id"] == permission["instrument"]["instrument_id"] == ETF
    assert binding["isin"] == permission["instrument"]["isin"] == "US78462F1030"
    assert market["historical_project_intake_at"] is None and market["venue"] == "XNAS"
    assert market["is_full_book_or_nbbo"] is False and market["execution_eligible"] is False
    cut = market["cuts"]["cut_092929500_et"]
    assert instant(cut["cutoff_at"]) == instant(CUT)

    period = pd.Period(PERIOD[:4] + "-" + PERIOD[4:], freq="M")
    schedule, cal = schedules(config, paths["frozen_comparison_calendar"], [pd.Period("2021-05"), period, period + 1])
    dates = schedule.groupby("month").session_date.max()
    ends = [dates[period - lag] for lag in range(12, 0, -1)]
    omitted = dates[period]
    assert ends[0] == "2022-07-29" and ends[-1] == "2023-06-30" and omitted == "2023-07-31"
    target_days = set(ends + [omitted, DAY, "2023-08-01"])
    rows = pq.read_table(paths["normalized_funds"], filters=[("ticker", "=", "SPY"),
                         ("date", "in", sorted(target_days))]).to_pylist()
    by_date = {record["date"]: record for record in rows}
    raw_path = PROJECT / receipts["funds"]["path"]
    raw = raw_spy_rows(raw_path, target_days)
    assert {record["date"]: record for record in raw} == by_date and len(raw) == len(rows) == len(target_days)
    assert all(row["lastupdated"] > DAY for row in rows)

    spec = spec_from_file_location("frozen_origin_factor", paths["frozen_mom12m_kernel"])
    kernel = module_from_spec(spec)
    spec.loader.exec_module(kernel)
    frame = pd.DataFrame([by_date[key] for key in ends], columns=["ticker", "date", "closeadj"])
    value = Fraction(by_date[ends[-1]]["closeadj"]) / Fraction(by_date[ends[0]]["closeadj"]) - 1
    rechecks = {}
    for delay in range(3):
        verdict = kernel.mom12m(frame, CUT, str(period), schedule, delay)
        assert verdict["status"] == "computed_engineering" and verdict["input_dates"] == ends
        assert abs(verdict["raw_value"] - float(value)) < 1e-12
        rechecks[str(delay)] = verdict["latest_available_at"]
    with localcontext() as ctx:
        ctx.prec = 28
        exact = str(Decimal(value.numerator) / Decimal(value.denominator))

    actions_rows = pq.read_table(paths["normalized_actions"], filters=[("ticker", "=", "SPY"),
                    ("date", ">=", "2023-06-01"), ("date", "<=", "2023-09-30")]).to_pylist()
    actions = sorted(actions_rows, key=lambda row: row["date"])
    actions_path = PROJECT / receipts["actions"]["path"]
    with ZipFile(actions_path) as archive:
        with archive.open("actions.csv") as stream:
            rows = csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8", newline=""))
            original_actions = sorted([row for row in rows if row["ticker"] == "SPY" and
                                       "2023-06-01" <= row["date"] <= "2023-09-30"],
                                      key=lambda row: row["date"])
    assert original_actions == actions
    assert [(row["date"], row["action"], row["value"]) for row in actions] == [
        ("2023-06-16", "dividend", "1.63837"), ("2023-09-15", "dividend", "1.58317")]
    assert all(row["date"] != DAY for row in actions)
    day = by_date[DAY]
    assert day["close"] == day["closeunadj"] and day["open"] == "441.18" and day["closeunadj"] == "438.15"
    session = schedule[schedule.session_date.eq(DAY)].iloc[0]
    cross = market["post_cutoff_opening_cross"]
    assert instant(CUT) < instant(session.open_at) < instant(cross["vendor_receive_utc"]) < instant(session.close_at)
    recent_book = cut["best_among_tracked_only"]
    assert recent_book["sell"]["first_subsequent_change"]["message_type"] == "D"
    assert instant(recent_book["sell"]["first_subsequent_change"]["vendor_receive_at"]) < instant(session.open_at)
    evidence = {
        "schema": "v12-spy-20230822-read-only-evidence/1",
        "historical_decision_probe_at": CUT,
        "instrument": {**binding, "symbol": identity["ticker"], "asset_class": identity["category"],
                       "identity_snapshot_received_at": receipts["tickers"]["received_at"],
                       "approved_for_etf_strategy": None},
        "permission": {"scope": permission["scope"], "execution_target_permitted": permission["can_create_execution_target"]},
        "score": {"period_id": PERIOD, "model_reference_only": True, "factor_id": "Mom12m",
                  "definition_version": definition["definition_version"], "raw_oriented_score": exact,
                  "exact_fraction": [value.numerator, value.denominator],
                  "source_rows": [{**by_date[date], "historical_first_delivery_at": None} for date in ends],
                  "score_month_close_excluded": omitted, "statistical_availability_assumptions_utc": rechecks,
                  "historical_signal_available_at": None, "cohort_percentile": None},
        "market": {"pin": PIN_MARKET, "venue": market["venue"], "nasdaq_stock_locate": market["stock_locate"],
                   "vendor_preopen": cut, "post_cutoff_opening_cross": cross,
                   "historical_project_intake_at": None, "project_archive_received_at": market["archive_received_in_2026"],
                   "project_opening_prefix_received_at": market["opening_archive_received_in_2026"],
                   "authorized_route": None, "applicable_own_quantity": None},
        "valuation": {"scheduled_open_at": session.open_at, "scheduled_close_at": session.close_at,
                      "daily_vendor_fields": day,
                      "historical_valuation_availability": None,
                      "contemporaneous_mark_delivery_receipt": None,
                      "nasdaq_cross_vs_vendor_daily_open_usd_per_share":
                          str(Decimal(cross["price_usd"]) - Decimal(day["open"])),
                      "unadjusted_daily_close_minus_nasdaq_print_usd_per_share":
                          str(Decimal(day["closeunadj"]) - Decimal(cross["price_usd"])),
                      "price_deltas_are_observations_without_a_position": True, "report_id": None},
        "distributions": {"observed_same_day_action_rows": [], "nearby_revised_vendor_rows": actions,
                          "same_day_no_action_statement_scope": "retrospective_Sharadar_census_only",
                          "historical_published_at": None, "issuer_pay_day": None, "actual_cash_posting_at": None},
        "source_receipts": receipts, "calendar_check": cal, "sources": inputs,
        "native_02_target": None, "03_book": None, "official_04_report": None, "order_authorization": False,
    }
    write(out / "same_cut_evidence.json", evidence)
    return evidence


def native_02(evidence, state):
    import pyarrow.parquet as pq
    sys.path.insert(0, str(LANES / "selection"))
    import selection as original
    contract, refs, sessions, batches, schedule = original.load_source()
    decisions = {day: (start, end) for day, start, end in sessions}
    entry = batches["Mom12m", PERIOD]
    metadata = json.loads(original.checked_bytes(entry["metadata"]))
    raw = original.checked_bytes(metadata["files"]["scores.csv"])
    ref = contract["inputs"]["eligibility"]
    eligibility = pq.read_table(ref["path"], filters=[("score_month", "=", int(PERIOD))],
                                columns=["security_id", "eligible"])
    member_rows = eligibility.to_pylist()
    ids = {item["security_id"] for item in member_rows if item["eligible"]}
    spy_rows = [item for item in member_rows if item["security_id"] == ETF]
    assert ETF not in ids
    score_at = schedule["Mom12m", PERIOD]
    cutoff = original.instant(CUT)
    accepted = original.receive_scores(entry, metadata, raw, ids, cutoff)
    assert len(accepted) == metadata["rows"] == 2880 and ETF not in accepted
    canonical = pq.read_table(contract["inputs"]["scores"]["path"],
                              filters=[("period_id", "=", PERIOD), ("factor_id", "=", "Mom12m")],
                              columns=["security_id", "score", "signal_available_at"]).to_pylist()
    assert len(canonical) == len(accepted)
    assert {row["security_id"]: row["score"] for row in canonical} == {
        key: float(value) for key, value in accepted.items()}
    assert all(original.instant(row["signal_available_at"]) == score_at for row in canonical)
    native_day = metadata["earliest_execution_session_date"]
    assert native_day == "2023-08-01" and decisions[native_day][1] < cutoff
    document = evidence.read_bytes()
    def expect(operation, reason):
        try:
            operation()
        except original.Rejected as error:
            assert str(error) == reason, (reason, error)
        else:
            raise AssertionError("Expected 02 rejection: " + reason)

    expect(lambda: original.checked_bytes({**metadata["files"]["scores.csv"], "path": str(evidence)}),
           "CONTENT_BINDING_MISMATCH")
    expect(lambda: original.parse_scores(document, ids, metadata, historical_percentile=True), "SCORE_SCHEMA_MISMATCH")
    # Isolate eligibility with a changed security ID on the first native control row.
    # The row stays in-memory as a negative probe. No ETF score clock or target is emitted.
    original_rows = raw.decode().splitlines()
    header, stock_row = original_rows[:2]
    columns = stock_row.split(",")
    columns[original.SCORE_COLUMNS.index("security_id")] = ETF
    test = ("\n".join((header, ",".join(columns))) + "\n").encode()
    expect(lambda: original.parse_scores(test, ids, metadata, historical_percentile=True), "INELIGIBLE_OR_UNKNOWN_SECURITY")
    policy = original.read_json(original.POLICY)
    assert PERIOD not in policy["periods"]
    sys.path.insert(0, str(PORTAL))
    from domains.user_config.store import SimulationPolicies, STRATEGIES
    policy_store = SimulationPolicies(state / "policies.sqlite3")
    scopes = {scope: policy_store.state(scope, CUT)["effective_status"] for scope in STRATEGIES}
    assert all(policy_store.state(scope, CUT)["effective"] is None for scope in STRATEGIES)
    result = {"native_source_file": str(Path(original.__file__)), "control_same_period_stock_scores": len(accepted),
              "native_eligibility_count": len(ids), "SPY_eligibility_rows": spy_rows,
              "stock_batch": {"score_clock": score_at.isoformat(), "earliest_execution": metadata["earliest_execution_at"],
                              "native_first_session_close": decisions[native_day][1].isoformat(),
                              "metadata_sha256": entry["metadata"]["sha256"],
                              "scores_sha256": metadata["files"]["scores.csv"]["sha256"],
                              "eligibility_sha256": ref["sha256"], "stock_fixture_period_contains_202307": False,
                              "stock_clock_is_not_etf_signal_clock": True},
              "changed_frozen_batch_source_rejected": "CONTENT_BINDING_MISMATCH",
              "research_document_rejected": "SCORE_SCHEMA_MISMATCH",
              "negative_id_substitution_rejected": "INELIGIBLE_OR_UNKNOWN_SECURITY",
              "native_policy_scope_status_at_same_cut": scopes, "ETF_scope_supported": "etf" in STRATEGIES,
              "ETF_target_created": False}
    print(json.dumps(result, ensure_ascii=False))


def audit(out):
    out.mkdir()
    state = out / "state"
    state.mkdir()
    databases = [STOCK / "state" / name for name in ("policies.sqlite3", "admitted_history.sqlite3")]
    original_sources = [CONFIG, MARKET, *databases, LANES / "selection/selection.py",
                        PORTAL / "domains/user_config/replay.py", PORTAL / "domains/user_config/store.py",
                        PORTAL / "domains/historical_performance/admitted.py", NATIVE / "historical_portfolio.py"]
    before = {path: sha(path) for path in original_sources}
    for path in databases:
        shutil.copyfile(path, state / path.name)
    states = {path: sha(path) for path in state.glob("*.sqlite3")}
    evidence = derive(out)
    evidence_path = out / "same_cut_evidence.json"
    commands = []
    def invoke(*args, code=0, reason=None):
        argv = [sys.executable, "-B", *map(str, args)]
        completed = subprocess.run(argv, cwd=PORTAL, capture_output=True, text=True, timeout=60)
        assert completed.returncode == code, (argv, completed.returncode, completed.stdout, completed.stderr)
        result = json.loads(completed.stdout)
        if reason is not None:
            assert result.get("reason") == reason, (argv, result)
        commands.append({"argv": argv, "exit": completed.returncode, "result": result})
        return result

    observed_02 = invoke(__file__, "02", out)
    assert invoke(__file__, "02", out) == observed_02
    replay = ("-m", "domains.user_config.replay", "--policy-db", state / "policies.sqlite3")
    for path in (evidence_path, MARKET):
        invoke(*replay, "start", "--policy-scope", "value", "--packet", path, "--packet-sha256", sha(path),
               code=2, reason="HISTORICAL_PACKET_NOT_APPROVED")
    invoke(*replay, "start", "--policy-scope", "etf", "--packet", evidence_path,
           "--packet-sha256", sha(evidence_path), code=2, reason="UNSUPPORTED_POLICY_SCOPE")
    unknown = sha(evidence_path)
    invoke(*replay, "read", "--run-id", unknown, code=2, reason="ADMITTED_RUN_UNKNOWN")
    perf = ("-m", "domains.historical_performance.admitted", "--state-dir", state)
    invoke(*perf, "publish", "--source-run-id", unknown, "--event-upper-seq", "0",
           "--experiment-id", "spy-20230822-no-target", "--policy-scope", "value", code=2, reason="ADMITTED_RUN_UNKNOWN")
    invoke(*perf, "read", "--source-run-id", unknown, "--decision-at", CUT,
           code=2, reason="ADMITTED_HISTORY_UNKNOWN")
    stock = read(STOCK / "Mom12m_report.json")["history"]
    report_id = stock["performance"]["report_id"]
    positive_04 = invoke(*perf, "read", "--source-run-id", stock["run"]["source_run_id"],
                         "--decision-at", datetime.now(timezone.utc).isoformat())
    assert report_id in json.dumps(positive_04)
    commands[-1]["result"] = {"report_id": report_id, "closing_nav": stock["performance"]["closing_nav"]}

    assert all(sha(path) == digest for path, digest in before.items())
    assert states == {path: sha(path) for path in state.glob("*.sqlite3")}
    for db in states:
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    write(out / "verification.json", {
        "status": "TIMED_EVIDENCE_VERIFIED_FORMAL_SPY_CHAIN_BLOCKED",
        "isolated_recomputed_at_utc": datetime.now(timezone.utc).isoformat(),
        "market_hash": PIN_MARKET, "same_cut_evidence_sha256": unknown,
        "recorded_as_of": CUT, "source_files_unchanged": {str(p): digest for p, digest in before.items()},
        "original_commands": commands, "raw_mom12m": evidence["score"]["raw_oriented_score"],
        "formal_targets": 0, "formal_03_runs": 0, "formal_04_reports": 0,
    })
    print(f"PASS same-cut evidence and {len(commands)} original subprocess probes")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("audit", "02"))
    parser.add_argument("out", type=Path)
    options = parser.parse_args()
    out = options.out.resolve()
    assert out.parent == HERE, "Run in a direct child of wave12"
    if options.mode == "audit":
        audit(out)
    else:
        native_02(out / "same_cut_evidence.json", out / "state")


if __name__ == "__main__":
    main()
