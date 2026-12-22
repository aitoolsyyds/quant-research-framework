"""Publish the accepted 2018 combined 03/04 research replay with PortalHistory."""
import argparse
from contextlib import closing
from datetime import timedelta
from decimal import Decimal
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
WAVE5 = HERE.parent / "wave5"
ACTUAL = WAVE5 / "actual"
ORIGINAL_2021 = HERE.parents[1] / "portal/wave3/sources.json"
sys.path[:0] = [str(PROJECT / "03_风控与交易执行/V1.2自有模拟"), str(HERE.parent / "wave4")]
from benchmark_2018 import build as benchmark_for
from historical_netting import for_04 as normalize
from historical_portfolio import load_book
from historical_portal_replay import http_readback
from history import PortalHistory
from performance import build_report, document, instant, require, timestamp

RESULT_SHA = "92491e1e531a3cb197f2bab3b860de886665250b5efca3f2371a6f03bd65aefd"
MODERATOR_SHA = "da64b0c23ddc699905f1693900509c2d4e76869a24fe02e296ef815744ac8b7f"
CANONICAL_SHA = "197fc949908f85afa00badaadeea1d6f4f4d3ff95d8bd93ea88de3078f17f0d4"
FIELD_NAMES = ("valuations", "closing_nav", "fees", "net_return_pct", "max_drawdown_pct", "valuation_as_of")


def sha(path):
    with path.open("rb") as f:
        return file_digest(f, "sha256").hexdigest()


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha(path)}


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    if path.exists():
        require(read(path) == value, "ARTIFACT_REPLAY_CONFLICT:" + path.name)
        return
    with path.open("x") as f:
        json.dump(value, f, ensure_ascii=False, indent=2)
        f.write("\n")


def open_lineage():
    accepted = ref(WAVE5 / "RESULT.json")
    moderator = ref(WAVE5 / "moderator_verification.json")
    require((accepted["sha256"], moderator["sha256"]) == (RESULT_SHA, MODERATOR_SHA), "WAVE5_ACCEPTANCE_DRIFT")
    result = read(PROJECT / accepted["path"])
    verified = read(PROJECT / moderator["path"])
    require(result["status"] == verified["status"] == "PASS" and verified["native_fills"] == 96
            and verified["modeled_net_fills"] == 93, "WAVE5_INDEPENDENT_ACCEPTANCE_MISSING")
    pins = {row["path"]: row["sha256"] for row in result["deliverables"]}

    def pinned(path):
        found = ref(path)
        require(found["sha256"] == pins[found["path"]], "WAVE5_SOURCE_DRIFT:" + path.name)
        return found

    refs = {name: pinned(ACTUAL / file) for name, file in (
        ("netting_sqlite", "combined.sqlite3"), ("combined_book", "combined_book.json"),
        ("original_04_input", "combined_04_input.json"), ("original_04_report", "combined_04_report.json"),
    )}
    db_path = PROJECT / refs["netting_sqlite"]["path"]
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "NETTING_SQLITE_FAILED")
        rows = db.execute("SELECT run_id,source_runs,payload,payload_sha256 FROM replay").fetchall()
    require(len(rows) == 1, "AMBIGUOUS_NETTING_RUN")
    netting_id, source_runs, encoded, payload_sha = rows[0]
    payload = json.loads(encoded)
    source_runs = json.loads(source_runs)
    original_run = read(PROJECT / pinned(WAVE5 / "first_run.json")["path"])
    require(document(payload) == (encoded, payload_sha) and original_run["run_id"] == netting_id
            and original_run["payload_sha256"] == payload_sha and original_run["source_runs"] == source_runs,
            "NETTING_PAYLOAD_DRIFT")
    book, ledger, original_report = (read(PROJECT / refs[key]["path"]) for key in
                                      ("combined_book", "original_04_input", "original_04_report"))
    require((book, ledger, original_report) == (payload["book"], payload["ledger_04"], payload["report_04"])
            and ledger == normalize(book, payload["availability_at"])
            and build_report(ledger) == original_report, "NETTING_04_PUBLICATION_INPUT_MISMATCH")
    native = {}
    for owner, run_id in sorted(source_runs.items()):
        sqlite_ref = pinned(ACTUAL / f"{owner}.sqlite3")
        native_book = load_book(PROJECT / sqlite_ref["path"], run_id)
        expected = book["strategies"][owner]
        require(native_book == payload["native_books"][owner] and run_id == expected["run_id"]
                and native_book["config"]["account_id"] == expected["account_id"]
                and document(native_book)[1] == expected["book_sha256"], "NATIVE_03_BINDING_MISMATCH:" + owner)
        native[owner] = {**expected, "sqlite": sqlite_ref, "native_terminal_ledger_id": native_book["events"][-1]["ledger_id"]}
    require(set(native) == set(book["strategies"]) == {"Mom12m", "AssetGrowth"}, "NATIVE_03_LEG_MISSING")
    input_window = [ledger["valuations"][0]["as_of"], ledger["valuations"][-1]["as_of"]]
    require(input_window == ["2018-03-01T14:30:00+00:00", "2018-06-01T13:30:00+00:00"], "SOURCE_WINDOW_MISMATCH")
    lineage = {
        "netting_run_id": netting_id, "netting_payload_sha256": payload_sha, "native_03": native,
        "artifacts": refs, "wave5_result": accepted, "wave5_moderator_verification": moderator,
        "original_04_report_id": original_report["report_id"], "window_utc": input_window,
    }
    return lineage, book, ledger, original_report


def benchmark(output, ledger, clock):
    artifact = output / "benchmark_evidence.json"
    if artifact.exists():
        return read(artifact)
    try:
        evidence = benchmark_for(ledger, clock)
    except (OSError, ValueError, KeyError, ArithmeticError) as error:
        evidence = {"status": "missing_exact_open_market", "reason": str(error), "benchmarks": {}}
    save(artifact, evidence)
    return evidence


def publish(output):
    lineage, book, ledger, original = open_lineage()
    require(ref(ORIGINAL_2021)["sha256"] == CANONICAL_SHA, "CANONICAL_2021_REGISTRY_DRIFT")
    output.mkdir(exist_ok=True)
    store = PortalHistory(output / "history.sqlite3")
    market_evidence = benchmark(output, ledger, store.now)
    baselines = market_evidence["benchmarks"]
    expected = build_report(ledger, baselines)
    require(all(expected[key] == original[key] for key in FIELD_NAMES), "MARKET_CHANGED_ORIGINAL_PORTFOLIO_METRICS")
    if baselines:
        fraction = Fraction(*market_evidence["net_fraction_independent"])
        displayed = Decimal(fraction.numerator) * 100 / Decimal(fraction.denominator)
        require(expected["benchmarks"]["market"]["status"] == "comparable"
                and expected["benchmarks"]["market"]["cumulative_net_return_pct"] == f"{displayed:.8f}",
                "INDEPENDENT_SPY_COMPARISON_MISMATCH")
    funding = book["research_config"]["initial_cash_per_strategy"]
    strategy = "combined:" + "+".join(sorted(funding))
    account, source_ledger = book["account_id"], ledger["source_ledger_id"]
    run_id = "history-" + source_ledger
    settings = {"account_id": account, "strategy_id": strategy, "currency": "USD",
                "budget": str(sum(Decimal(amount) for amount in funding.values())),
                "max_positions": 20, "max_order_qty": "1000"}
    store.save_draft("2018-overlap-draft", settings)
    store.activate("2018-overlap-research-config", "2018-overlap-draft")
    with store.transaction() as db:
        old = store.read_record(db, "run", run_id, required=False)
    started = store.start_run(run_id, account, strategy, old["started_at"] if old else store.now(),
                              source_run_id=source_ledger, historical_replay=True)
    binding = {"run_id": run_id, "report_id": expected["report_id"], "source_ledger_id": source_ledger, **lineage}
    with store.transaction(write=True) as db:
        store.put(db, "source_binding", run_id, run_id, binding)
    publication = store.publish(run_id, ledger, book, baselines)
    require(store.publish(run_id, ledger, book, baselines) == publication, "PORTAL_PUBLICATION_RETRY_CHANGED")
    at = publication["feedback_available_at"]
    immediately_before = timestamp((instant(at) - timedelta(microseconds=1)).isoformat())
    valuation_time = expected["valuation_as_of"]
    require(publication["availability_clock"] == "wall_clock_utc"
            and instant(valuation_time) < instant(started["started_at"]) <= instant(at)
            and instant(expected["first_input_complete_at"]) <= instant(at), "PORTAL_PUBLICATION_BACKDATED")
    first = http_readback(store.path, run_id, at, immediately_before)
    history, feedback, earlier = http_readback(store.path, run_id, at, immediately_before)
    require(first == (history, feedback, earlier), "PORTAL_HTTP_REOPEN_DRIFT")
    require(history["performance"] == expected and history["original_ledger"] == book
            and history["normalized_ledger"] == ledger and history["original_publication"] == publication
            and history["benchmark_inputs"] == baselines, "PORTAL_BOUND_REPORT_MISMATCH")
    require(earlier == {"status": "not_yet_available"} and feedback["status"] == "available"
            and feedback["feedback"]["available_at"] == at
            and feedback["feedback"]["report_id"] == expected["report_id"]
            and feedback["feedback"]["evidence_type"] == "historical_replay_performance",
            "PORTAL_MICROSECOND_BOUNDARY_MISMATCH")
    reopened = PortalHistory(store.path)
    with reopened.transaction() as db:
        require(reopened.read_record(db, "source_binding", run_id) == binding, "PORTAL_NATIVE_BINDING_READBACK")
        require(db.execute("SELECT COUNT(*) FROM portal_records WHERE kind='publication'").fetchone() == (1,),
                "DUPLICATE_PORTAL_PUBLICATION")
    require(reopened.feedback(run_id, valuation_time) is None, "HISTORICAL_VALUATION_TIME_LEAK")
    require(ref(ORIGINAL_2021)["sha256"] == CANONICAL_SHA
            and all(ref(PROJECT / row["path"]) == row for row in lineage["artifacts"].values())
            and all(ref(PROJECT / row["sqlite"]["path"]) == row["sqlite"] for row in lineage["native_03"].values()),
            "PORTAL_SOURCE_BYTES_CHANGED")
    receipt = {
        "status": "PASS_WALL_CLOCK_PORTAL_REPLAY_AND_NATIVE_BINDINGS", "publication": publication,
        "valuation_time_feedback": {"decision_at": valuation_time, "status": "not_yet_available"},
        "before_publication_decision_at": immediately_before, "before_publication": earlier,
        "feedback": feedback, "history": history, "source_binding": binding,
        "readback": {"service_generations": 2, "same_http_responses": True, "publication_rows": 1},
    }
    save(output / "source_binding.json", binding)
    save(output / "portal_receipt.json", receipt)
    save(output / "published_04_report.json", expected)
    print(json.dumps({"status": receipt["status"], "run_id": run_id, "published_at_utc": at,
                      "feedback_before": immediately_before, "report_id": expected["report_id"],
                      "closing_nav": expected["closing_nav"], "market": expected["benchmarks"]["market"]}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    require(output.is_relative_to(HERE) and output != HERE, "OUTPUT_MUST_BE_IN_WAVE6")
    publish(output)
