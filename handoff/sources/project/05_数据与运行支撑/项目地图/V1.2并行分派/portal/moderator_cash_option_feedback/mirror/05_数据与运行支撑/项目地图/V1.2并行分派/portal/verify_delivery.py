"""Acceptance replay using the frozen P1 SQLite and the native continuous 03 export."""
import argparse
from contextlib import closing
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

from history import PortalHistory, utc_now
from ledger_inputs import P1_RUN_ID, P2, load_p1, normalize_continuous
from performance import BASIS, build_report, document, instant


HERE = Path(__file__).resolve().parent
CONTINUOUS_RUN = "SIM-CONTINUOUS-04"
STRATEGY = "SIM-VALUE"
ACCOUNT = "SIM-ACCOUNT"


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def rejected(operation, expected):
    try:
        operation()
    except ValueError as exc:
        assert str(exc) == expected, (expected, str(exc))
    else:
        raise AssertionError(f"expected {expected}")


def settings(source):
    return {key: source[key] for key in (
        "account_id", "strategy_id", "currency", "budget", "max_order_qty", "max_positions")}


def at(value):
    return value.isoformat().replace("+00:00", "Z")


def initialize(path, legacy, draft):
    effective_at = legacy["config"]["effective_at"]
    start = legacy["started_at"]
    clock = [instant(effective_at) - timedelta(minutes=1)]
    store = PortalHistory(path, clock=lambda: clock[0])
    store.save_draft("P1-ORIGINAL-DRAFT", settings(legacy["config"]))
    store.activate("CONFIG-01", "P1-ORIGINAL-DRAFT", effective_at)
    clock[0] = instant(start)
    store.start_run(P1_RUN_ID, ACCOUNT, STRATEGY, start, legacy["opportunity"], P1_RUN_ID)
    store.start_run(CONTINUOUS_RUN, ACCOUNT, STRATEGY, start, legacy["opportunity"])
    clock[0] += timedelta(minutes=1)
    store.save_draft("CONFIG-02", settings(draft))
    assert store.config_history(ACCOUNT, STRATEGY, store.now())["effective"]["config_id"] == "CONFIG-01"
    store.activate("CONFIG-NEW", "CONFIG-02", at(clock[0] + timedelta(minutes=1)))
    clock[0] += timedelta(minutes=2)
    assert store.config_history(ACCOUNT, STRATEGY, store.now())["effective"]["config_id"] == "CONFIG-NEW"
    store.start_run("SIM-NEW-CONFIG", ACCOUNT, STRATEGY, store.now())
    assert store.history("SIM-NEW-CONFIG")["config"]["budget"] == draft["budget"]
    assert store.history(P1_RUN_ID)["config"]["budget"] == legacy["config"]["budget"]
    return store, clock


def benchmark_fixture(ledger):
    windows = zip(ledger["valuations"], ledger["valuations"][1:])
    market, pool = [], []
    for index, (opening, closing) in enumerate(windows, start=1):
        period = {"start_at": opening["as_of"], "end_at": closing["as_of"],
                  "available_at": at(instant(closing["as_of"]) + timedelta(minutes=7))}
        market.append({**period, "gross_return": "0.012", "cost_fraction": "0.002"})
        pool.append({**period, "cost_fraction": "0.005",
                     "eligibility": {"snapshot_id": f"SIM-ELIGIBLE-{index}", "complete": True,
                                     "as_of": opening["as_of"], "available_at": opening["as_of"],
                                     "members": ["SIM-SURVIVOR", "SIM-LATER-DELISTED"]},
                     "member_gross_returns": {"SIM-SURVIVOR": "0.06", "SIM-LATER-DELISTED": "-0.04"}})
    common = {"scope": ledger["scope"], "currency": "USD", "return_basis": BASIS,
              "valuation_basis": ledger["valuation_basis"], "source": "synthetic_benchmark_acceptance_fixture",
              "license_ref": "project_synthetic", "version": "1", "cost_policy": "explicit_start_nav_fraction"}
    return {kind: {**common, "kind": kind, "periods": periods, "benchmark_id": f"SIM-{kind}"}
            for kind, periods in (("market", market), ("eligible_universe_equal_weight", pool))}


def fetch(base, route):
    try:
        with urlopen(base + route, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def probe_process(db_path, run_id, decision_before, decision_after):
    command = [sys.executable, "-B", str(HERE / "portal_api.py"), "--db", str(db_path), "serve", "--port", "0"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            base = process.stdout.readline().strip()
            assert base.startswith("http://127.0.0.1:"), base
            root = f"/api/performance/runs/{run_id}"
            configs = "/api/performance/configs?" + urlencode({"account_id": ACCOUNT, "strategy_id": STRATEGY,
                                                               "at": decision_after})
            statuses = {
                "history": fetch(base, root),
                "configs": fetch(base, configs),
                "before": fetch(base, root + "/feedback?" + urlencode({"decision_at": decision_before})),
                "after": fetch(base, root + "/feedback?" + urlencode({"decision_at": decision_after})),
                "unknown_run": fetch(base, "/api/performance/runs/NO-RUN"),
                "unknown_route": fetch(base, "/api/none"),
            }
        finally:
            process.terminate()
            exit_code = process.wait(timeout=5)
    assert statuses["history"][0] == statuses["configs"][0] == statuses["after"][0] == statuses["before"][0] == 200
    assert statuses["unknown_run"][0] == statuses["unknown_route"][0] == 404
    assert statuses["configs"][1]["effective"]["config_id"] == "CONFIG-NEW"
    assert statuses["before"][1]["status"] == "not_yet_available"
    assert statuses["after"][1]["status"] == "available"
    return statuses, command, exit_code


def correction_check(store, clock, report, ledger):
    corrected = deepcopy(ledger)
    corrected["source_ledger_id"] = "SYNTHETIC-LATE-CORRECTION"
    raw = {"fixture": "late_correction", "supersedes": ledger["source_ledger_id"], "corrected_cash": "957.00"}
    corrected["source_ledger_sha256"] = document(raw)[1]
    corrected["valuations"][-1]["cash"] = raw["corrected_cash"]
    corrected["valuations"][-1]["event_upper_seq"] += 1
    originally_available_at = store.now()
    clock[0] += timedelta(minutes=15)
    corrected["valuations"][-1]["available_at"] = store.now()
    rejected(lambda: store.publish(P1_RUN_ID, corrected, raw, supersedes="wrong"),
             "CORRECTION_MUST_SUPERSEDE_CURRENT_REPORT")
    correction = store.publish(P1_RUN_ID, corrected, raw, supersedes=report["report_id"])
    assert store.publish(P1_RUN_ID, corrected, raw, supersedes=report["report_id"]) == correction
    historical = store.history(P1_RUN_ID)
    assert historical["performance"] == report
    assert historical["original_ledger"]["cash"] == "959.00"
    assert historical["corrections"][0]["report"]["closing_nav"] == "997.00"
    assert historical["latest_report_id"] == correction["report_id"]
    assert report["report_id"] == store.feedback(P1_RUN_ID, originally_available_at)["report_id"]
    assert correction["report_id"] == store.feedback(P1_RUN_ID, store.now())["report_id"]
    return historical


def benchmark_negative_cases(ledger, baselines):
    modified = deepcopy(baselines)
    modified["market"]["currency"] = "EUR"
    pool = modified["eligible_universe_equal_weight"]["periods"][0]
    del pool["member_gross_returns"]["SIM-LATER-DELISTED"]
    report = build_report(ledger, modified)
    assert report["benchmarks"]["market"]["reason"] == "BENCHMARK_BASIS_MISMATCH"
    assert report["benchmarks"]["eligible_universe_equal_weight"]["missing_members"] == ["SIM-LATER-DELISTED"]
    missing, foreign = (report["benchmarks"][kind]["reason"] for kind in ("eligible_universe_equal_weight", "market"))
    modified = deepcopy(baselines)
    modified["market"]["periods"][0]["start_at"] = "2026-12-05T00:00:00Z"
    pool = modified["eligible_universe_equal_weight"]["periods"][0]
    pool["eligibility"]["available_at"] = pool["end_at"]
    report = build_report(ledger, modified)
    assert report["benchmarks"]["market"]["reason"] == "BENCHMARK_WINDOW_MISMATCH"
    assert report["benchmarks"]["eligible_universe_equal_weight"]["reason"] == "ELIGIBILITY_NOT_POINT_IN_TIME"
    unpriced = deepcopy(ledger)
    held_point = next(point for point in unpriced["valuations"] if point["positions"])
    del held_point["positions"][0]["mark"]
    rejected(lambda: build_report(unpriced), "VALUATION_MARK_MISSING")
    return [missing, foreign, "BENCHMARK_WINDOW_MISMATCH", "ELIGIBILITY_NOT_POINT_IN_TIME", "VALUATION_MARK_MISSING"]


def wall_clock_check(path, legacy, p1_ledger):
    store = PortalHistory(path)
    store.save_draft("WALL-DRAFT", settings(legacy["config"]))
    store.activate("WALL-CONFIG", "WALL-DRAFT")
    store.activate("WALL-CONFIG", "WALL-DRAFT")  # Immediate activation remains idempotent.
    run_id = "WALL-CLOCK-SYNTHETIC"
    start = store.now()
    store.start_run(run_id, ACCOUNT, STRATEGY, start)
    ledger = deepcopy(p1_ledger)
    ledger["execution_config_id"] = "WALL-CONFIG"
    ledger["valuations"][0].update(as_of=start, available_at=start)
    closing = at(utc_now())
    assert instant(closing) > instant(start)
    ledger["valuations"][-1].update(as_of=closing, available_at=closing)
    ledger["valuations"][-1]["positions"][0]["mark"].update(as_of=closing, available_at=closing)
    raw = {"fixture": "wall_clock_only", "valuation_as_of": closing}
    ledger["source_ledger_id"] = "SIM-WALL-SOURCE"
    ledger["source_ledger_sha256"] = document(raw)[1]
    before_publish = utc_now()
    receipt = store.publish(run_id, ledger, raw)
    after_publish = utc_now()
    available_at = instant(receipt["feedback_available_at"])
    assert before_publish <= available_at <= after_publish
    assert store.feedback(run_id, at(available_at - timedelta(microseconds=1))) is None
    assert store.feedback(run_id, at(available_at))["availability_clock"] == "wall_clock_utc"
    return {"valuation_as_of": closing, "publication_observation_start": at(before_publish),
            "publication_observation_end": at(after_publish), **receipt}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    cli.add_argument("--continuous-ledger", type=Path)
    cli.add_argument("--continuous-navs", nargs="+")
    cli.add_argument("--continuous-fees")
    args = cli.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    p1_db = P2 / "portal_demo_history.sqlite3"
    source_before = sha256(p1_db.read_bytes()).hexdigest()
    legacy, p1_ledger, draft = load_p1(p1_db)
    with TemporaryDirectory(dir=args.out) as temporary:
        db_path = Path(temporary) / "portal.sqlite3"
        store, clock = initialize(db_path, legacy, draft)
        p1_source = legacy["original_ledger"]
        p1_report = build_report(p1_ledger)
        assert p1_report["closing_nav"] == legacy["performance"]["closing_nav"] == "999.00"
        assert p1_report["opening_nav"] == "1000.00"
        assert p1_report["fees"] == "1.00"
        assert p1_report["max_drawdown_pct"] == p1_report["net_return_pct"] == "-0.10000000"
        assert p1_report["max_drawdown_interval"] == {"peak_at": p1_ledger["valuations"][0]["as_of"],
            "trough_at": p1_ledger["valuations"][-1]["as_of"], "recovered_at": None}
        assert p1_report["underwater_at_end"]
        assert all(row["status"] == "missing" for row in p1_report["benchmarks"].values())
        rejected(lambda: store.publish(P1_RUN_ID, p1_ledger, p1_source), "REPORT_INPUTS_NOT_AVAILABLE")
        clock[0] = instant(p1_report["first_input_complete_at"]) + timedelta(minutes=40)
        p1_pub = store.publish(P1_RUN_ID, p1_ledger, p1_source)
        assert p1_pub == store.publish(P1_RUN_ID, p1_ledger, p1_source)
        assert store.feedback(P1_RUN_ID, p1_report["valuation_as_of"]) is None
        assert store.feedback(P1_RUN_ID, store.now())["report_id"] == p1_report["report_id"]
        p1_history = correction_check(store, clock, p1_report, p1_ledger)
        write_json(args.out / "p1_history.json", p1_history)
        run_id, published = P1_RUN_ID, p1_pub
        rejection_cases = []
        if args.continuous_ledger:
            assert args.continuous_navs and args.continuous_fees
            source = json.loads(args.continuous_ledger.read_bytes())
            ledger = normalize_continuous(source)
            baselines = benchmark_fixture(ledger)
            write_json(args.out / "benchmark_fixture.json", baselines)
            report = build_report(ledger, baselines)
            assert [point["nav"] for point in report["valuations"]] == args.continuous_navs
            assert report["fees"] == args.continuous_fees
            navs = [Decimal(value) for value in args.continuous_navs]
            expected_dd = min(value / max(navs[:index + 1]) - 1 for index, value in enumerate(navs))
            assert report["max_drawdown_pct"] == f"{expected_dd * 100:.8f}"
            for kind, increment in (("market", Decimal("1.01")), ("eligible_universe_equal_weight", Decimal("1.005"))):
                baseline_return = increment ** (len(navs) - 1) - 1
                baseline = report["benchmarks"][kind]
                assert baseline["status"] == "comparable"
                assert baseline["cumulative_net_return_pct"] == f"{baseline_return * 100:.8f}"
                active = navs[-1] / navs[0] - 1 - baseline_return
                assert baseline["active_return_percentage_points"] == f"{active * 100:.8f}"
            rejection_cases = benchmark_negative_cases(ledger, baselines)
            altered = deepcopy(source)
            altered["events"][0]["ledger"]["cash"] = "99.99"
            rejected(lambda: normalize_continuous(altered), "LEDGER_NOT_RECONCILED")
            require_completion = instant(report["first_input_complete_at"])
            clock[0] = require_completion - timedelta(seconds=1)
            rejected(lambda: store.publish(CONTINUOUS_RUN, ledger, source, baselines), "REPORT_INPUTS_NOT_AVAILABLE")
            clock[0] = require_completion + timedelta(minutes=3)
            published = store.publish(CONTINUOUS_RUN, ledger, source, baselines)
            run_id = CONTINUOUS_RUN
            write_json(args.out / "continuous_history.json", store.history(run_id))
        decision_before = at(instant(published["feedback_available_at"]) - timedelta(microseconds=1))
        decision_after = published["feedback_available_at"]
        first, command, first_exit = probe_process(db_path, run_id, decision_before, decision_after)
        second, _, second_exit = probe_process(db_path, run_id, decision_before, decision_after)
        assert first == second and first_exit == second_exit == -15
        assert first["history"][1]["config"]["config_id"] == "CONFIG-01"
        assert first["history"][1]["run"]["opportunity"] == legacy["opportunity"]
        demo_temp = Path(temporary) / "portal_demo.sqlite3"
        with closing(sqlite3.connect(db_path)) as db, closing(sqlite3.connect(demo_temp)) as demo:
            db.backup(demo)
        demo_temp.replace(args.out / "portal_demo.sqlite3")
        with sqlite3.connect(db_path) as db:
            db.execute("UPDATE portal_records SET digest = 'corrupt' WHERE kind = 'run' AND id = ?", (run_id,))
        rejected(lambda: store.history(run_id), "HISTORY_HASH_MISMATCH")
        wall_clock = wall_clock_check(Path(temporary) / "wall-clock.sqlite3", legacy, p1_ledger)
    assert sha256(p1_db.read_bytes()).hexdigest() == source_before
    receipt = {"scope": "actual CLI and SQLite on synthetic data", "p1_source_db_sha256": source_before,
               "p1_source_ledger_id": p1_source["ledger_id"], "p1_report_id": p1_report["report_id"],
               "p1_late_correction_preserves_original": True,
               "closed_positions_source_file_sha256": sha256(args.continuous_ledger.read_bytes()).hexdigest()
               if args.continuous_ledger else None,
               "continuous_checks": rejection_cases, "http_command": command,
               "http_exit_codes_after_intentional_shutdown": [first_exit, second_exit],
               "http_same_after_restart": True, "http_statuses": {key: value[0] for key, value in first.items()},
               "pinned_config_after_restart": first["history"][1]["config"]["config_id"],
               "current_config_after_restart": first["configs"][1]["effective"]["config_id"],
               "feedback_before_available": first["before"][1], "feedback_when_available": first["after"][1],
               "corrupt_history_rejected": True, "wall_clock_publication": wall_clock}
    write_json(args.out / "verification.json", receipt)
    print(json.dumps(receipt, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
