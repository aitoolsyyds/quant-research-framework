"""Publish the actual 03/04 historical replay into Portal with a wall-clock receipt."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import urlopen

from historical_03_to_04 import LANES, require, load_book
from history import PortalHistory
from performance import instant


def json_file(path):
    return json.loads(path.read_bytes())


def http_readback(db, run_id, at, before):
    command = [sys.executable, "-B", str(LANES / "portal/portal_api.py"), "--db", str(db),
               "serve", "--port", "0"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) as service:
        try:
            base = service.stdout.readline().strip()
            require(base.startswith("http://127.0.0.1:"), "PORTAL_SERVICE_NOT_READY")
            path = base + "/api/performance/runs/" + run_id

            def get(url):
                with urlopen(url, timeout=5) as response:
                    require(response.status == 200, "PORTAL_HTTP_ERROR")
                    return json.load(response)

            return (get(path), get(path + "/feedback?" + urlencode({"decision_at": at})),
                    get(path + "/feedback?" + urlencode({"decision_at": before})))
        finally:
            service.terminate()


def verify(source, output):
    book = json_file(source / "03_book.json")
    require(load_book(source / "ledger.sqlite3", book["run_id"]) == book, "SOURCE_LEDGER_FILE_MISMATCH")
    inputs = json_file(source / "04_ledger_input.json")
    report = json_file(source / "04_report.json")
    baselines = json_file(source / "benchmarks.json")
    output.mkdir(exist_ok=False)
    db = output / "history.sqlite3"
    store = PortalHistory(db)
    config = book["config"]
    settings = dict(account_id=config["account_id"], strategy_id=config["strategy_id"], currency=config["currency"],
                    budget=config["starting_cash"], max_positions=config["max_positions"],
                    max_order_qty=config.get("mvp_risk_limits", {}).get("max_order_qty", "1000"))
    store.save_draft("mom12m-draft", settings)
    store.activate("mom12m-research-config", "mom12m-draft")
    run_id = "history-" + book["run_id"]
    run = store.start_run(run_id, config["account_id"], config["strategy_id"], store.now(),
                          source_run_id=book["run_id"], historical_replay=True)
    before = (instant(run["started_at"]) - timedelta(microseconds=1)).isoformat()
    publication = store.publish(run_id, inputs, book, baselines)
    at = publication["feedback_available_at"]
    require(instant(report["valuation_as_of"]) < instant(run["started_at"]) <= instant(at)
            and publication["availability_clock"] == "wall_clock_utc", "FEEDBACK_WAS_BACKDATED")
    require(store.publish(run_id, inputs, book, baselines) == publication, "PUBLICATION_REPLAY_CHANGED")
    with_first_process = http_readback(db, run_id, at, before)
    after_restart = http_readback(db, run_id, at, before)
    require(with_first_process == after_restart, "PORTAL_HISTORY_CHANGED_AFTER_RESTART")
    history, feedback, earlier = after_restart
    require(history["performance"] == report and history["original_ledger"] == book
            and history["normalized_ledger"] == inputs and history["benchmark_inputs"] == baselines,
            "PORTAL_DID_NOT_READ_THE_PUBLISHED_CHAIN")
    require(earlier == {"status": "not_yet_available"} and feedback["status"] == "available"
            and feedback["feedback"]["evidence_type"] == "historical_replay_performance"
            and feedback["feedback"]["report_id"] == report["report_id"], "FEEDBACK_AVAILABILITY_ERROR")
    (output / "portal_receipt.json").write_text(json.dumps(dict(
        status="PASS_HISTORY_AND_FEEDBACK_AFTER_PROCESS_RESTART", history=history, feedback=feedback,
        before_publication=earlier), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Portal reopened with report {report['report_id']} and feedback available at {at}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    verify(args.source, args.output)
