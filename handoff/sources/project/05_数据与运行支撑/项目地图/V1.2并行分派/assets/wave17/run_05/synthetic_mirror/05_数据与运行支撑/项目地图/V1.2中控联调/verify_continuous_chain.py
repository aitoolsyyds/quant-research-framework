"""Replay three synthetic sessions through 03, 04 and the Portal store."""
import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

from continuous_report import WORK, build
from history import PortalHistory
from performance import document

EXEC = WORK / "execution/continuous_paper.py"
MARKET = WORK / "execution/market_fixture.json"
P1 = WORK.parent / "V1.2_P2固定样例联验/one_command_run_002/02_target.json"


def exercise(out):
    out.mkdir(parents=True, exist_ok=False)
    book_db = out / "execution.sqlite3"
    market_sha = sha256(MARKET.read_bytes()).hexdigest()
    calls = []

    def save(name, data):
        path = out / (name + ".json")
        with path.open("x", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
        return path

    def step(name, *args):
        command = [sys.executable, "-B", str(EXEC), "--db", str(book_db), *map(str, args)]
        r = subprocess.run(command, check=False, capture_output=True, text=True)
        entry = {"step": name, "argv": command, "exit": r.returncode}
        calls.append(entry)
        with (out / "commands.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if r.returncode:
            (out / (name + ".stderr.txt")).write_text(r.stderr, encoding="utf-8")
            r.check_returncode()
        body = json.loads(r.stdout)
        save(name, body)
        return body

    target = json.loads(P1.read_bytes())
    account = target["target"]["account_id"]
    strategy = target["target"]["strategy_id"]
    previous = None
    days = (
        ("day1", "2026-12-08T14:30:00Z", "10.000000", "10.50", "1.00", None, 2, True),
        ("day2", "2026-12-09T14:30:00Z", "2.000000", "11.00", "1.00", "10.50", 2, False),
        ("day3", "2026-12-10T14:30:00Z", "5.000000", "10.00", "0.75", None, 1, False),
    )
    for day, opening, desired, cap, fee, floor, slices, cancel in days:
        if previous is not None:
            body = dict(target["target"])
            body.pop("sell_price_floor", None)
            body.update(market_fixture_sha256=market_sha, market_context_id=day,
                        target_quantity=desired, buy_price_cap=cap, fee_cap=fee,
                        position_id=previous["ledger_id"], decision_at=opening[:10] + "T14:00:00Z",
                        earliest_execution_at=opening, expires_at=opening[:10] + "T20:00:00Z")
            if floor:
                body["sell_price_floor"] = floor
            target = {"status": "TARGET", "target": body, "target_id": document(body)[1]}
        target_path = save(day + "_target", target)
        id_args = ("advance", "--target-id", target["target_id"])
        step(day + "_submit", "submit", "--target", target_path,
             "--market", MARKET, "--market-sha256", market_sha, "--context", day)
        step(day + "_claim", *id_args, "--event-id", day + "-claim", "--kind", "claim", "--at", opening)
        for number in range(1, slices + 1):
            previous = step(f"{day}_match{number}", *id_args, "--kind", "match",
                            "--event-id", f"{day}-match{number}", "--at", opening, "--slice", number)
        if cancel:
            previous = step(day + "_cancel", *id_args, "--kind", "cancel", "--event-id", day + "-cancel",
                            "--at", opening[:10] + "T14:31:00Z")
    book = step("03_history", "history", "--account", account)
    assert [r["quantity"] for r in book["periods"]] == ["4.000000", "2.000000", "5.000000"]
    assert [r["cash"] for r in book["periods"]] == ["959.00", "980.00", "952.25"]

    output = build(out / "03_history.json", None)
    report = output["report"]
    assert report["closing_nav"] == "997.25" and report["fees"] == "2.75"
    assert [p["nav"] for p in report["valuations"]] == ["1000.00", "999.00", "1002.00", "997.25"]
    assert report["max_drawdown_interval"]["peak_at"] == "2026-12-09T14:30:00Z"
    assert report["max_drawdown_interval"]["trough_at"] == "2026-12-10T14:30:00Z"
    save("04_report", report)

    clock = ["2026-12-07T19:59:00Z"]
    now = lambda: datetime.fromisoformat(clock[0].replace("Z", "+00:00"))
    portal_db = out / "portal.sqlite3"
    storage = PortalHistory(portal_db, clock=now)
    storage.save_draft("P1-DRAFT", {"account_id": account, "strategy_id": strategy, "currency": "USD",
                                  "budget": "1000.00", "max_order_qty": "10.000000", "max_positions": 3})
    storage.activate("CONFIG-01", "P1-DRAFT", "2026-12-07T20:00:00Z")
    clock[0] = "2026-12-07T21:06:00Z"
    run_id = "P1-CONTINUOUS-" + report["report_id"]
    assert storage.start_run(run_id, account, strategy, clock[0], source_run_id=report["source_ledger_id"])["config_id"] == "CONFIG-01"
    assert storage.feedback(run_id, "2026-12-10T14:31:00Z") is None

    clock[0] = "2026-12-10T14:31:00Z"
    publication = storage.publish(run_id, output["normalized_ledger"], book)
    assert storage.publish(run_id, output["normalized_ledger"], book) == publication
    reopened = PortalHistory(portal_db, clock=now)
    history = reopened.history(run_id)
    assert history["performance"] == report and history["original_ledger"] == book
    assert reopened.feedback(run_id, "2026-12-10T14:30:59Z") is None
    assert reopened.feedback(run_id, clock[0])["report_id"] == report["report_id"]
    save("portal_history", history)
    artifact_names = ("03_history.json", "04_report.json", "portal_history.json", "commands.jsonl")
    result = {"status": "PASS", "scope": "synthetic_only", "run_id": run_id, "calls": len(calls),
              "nav": report["closing_nav"], "max_drawdown_pct": report["max_drawdown_pct"],
              "feedback_available_at": publication["feedback_available_at"],
              "artifacts": {k: sha256((out / k).read_bytes()).hexdigest() for k in artifact_names}}
    save("result", result)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    exercise(parser.parse_args().output.resolve())
