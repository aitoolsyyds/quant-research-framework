"""Run one real-data research replay through the existing 01–05 and Portal paths."""

import argparse
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys
from urllib.request import ProxyHandler, build_opener

import historical_03_to_04 as historical
import historical_portal_replay as portal
from historical_risk import FIELDS, audit
from selection import checked_bytes


CASE_DIR = historical.LANES / "research/wave14"
HERE = Path(__file__).resolve().parent
POLICY_URL = "http://127.0.0.1:8765/api/user-config?strategy=value"


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def select_history(output, draft):
    rebuilt = subprocess.run([sys.executable, "-B", str(CASE_DIR / "build_case.py"), "replay"],
                             cwd=historical.PROJECT, check=True, capture_output=True).stdout
    historical.require(rebuilt == (CASE_DIR / "mara_case.json").read_bytes(), "01_REPLAY_CARD_CHANGED")
    case = json.loads(rebuilt)
    sys.path.insert(0, str(CASE_DIR))
    from research_intake import ResearchReceipts

    receipt_store = ResearchReceipts(output / "research.sqlite3")
    receipt = receipt_store.receive()
    historical.require(receipt_store.known(receipt["receipt_id"], receipt["received_at"]) == receipt
                       and receipt["status"] == "RESEARCH_EVIDENCE_ACCEPTED", "02_RESEARCH_READBACK_FAILED")
    write_json(output / "01_card.json", case["card"])
    write_json(output / "02_research_receipt.json", receipt)

    source = case["originating_02_research_target"]["target_file"]
    original = json.loads(checked_bytes(source))
    security = case["card"]["licensed_score_security_id"]
    position, = [row for row in original["target"]["positions"] if row["security_id"] == security]
    historical.require(position["rank"] == 1 and Decimal(position["score"]) > 0
                       and receipt["original_02_target_id"] == original["target_id"], "02_RANK_OR_SOURCE_CHANGED")
    # For this one-stock integration run, allocate half the cap to leave room for price changes.
    weight = Decimal(draft["max_position_pct"]) / 200
    target = original["target"] | {
        "positions": [position | {"target_weight": str(weight)}],
        "cash_weight": str(1 - weight),
        "bindings": original["target"]["bindings"] | {
            "historical_mvp": {
                "parent_target_id": original["target_id"],
                "research_observation_id": receipt["receipt_id"],
                "paper_simulation_only": True,
            }
        },
    }
    selected = {"status": "TARGET", "target_id": historical.document(target)[1], "target": target}
    write_json(output / "02_target.json", selected)
    return selected, security


def price_replay(output, target, security, draft):
    original, _ = historical.prepare()
    period, = [row for row in original["periods"]
               if row["target"]["target"]["period_id"] == target["target"]["period_id"]]
    opening = {security: period["open_prices"][security]}
    closing = {security: period["close_prices"][security]}
    source_hash = original["source_bindings"]["sha256"]
    period = period | {
        "target": target,
        "open_prices": opening,
        "close_prices": closing,
        "cash_per_unit": {security: period["cash_per_unit"][security]},
        "open_ref": historical.document([source_hash, period["open_at"], opening])[1],
        "close_ref": historical.document([
            source_hash, period["close_at"], closing, original["research_report_sha256"]
        ])[1],
    }
    limits = {key: draft[key] for key in (*FIELDS, "max_positions")}
    config = original["config"] | {
        "account_id": "v12-local-historical-mvp",
        "starting_cash": str(Decimal(draft["budget"]).quantize(Decimal("0.01"))),
        "effective_at": target["target"]["decision_at"],
        "max_positions": draft["max_positions"],
        "mvp_risk_limits": limits,
    }
    packet = original | {"config": config, "periods": [period]}
    path = output / "ledger.sqlite3"
    book = historical.persist(path, packet)
    historical.require(historical.load_book(path, book["run_id"]) == book
                       and historical.persist(path, packet) == book, "03_LEDGER_REPLAY_CHANGED")
    risk = audit(book["events"], {key: Decimal(limits[key]) for key in FIELDS}, limits["max_positions"])
    fills = historical.verify(book)
    write_json(output / "05_market_input.json", {
        "source_bindings": packet["source_bindings"],
        "open_at": period["open_at"], "open_prices": opening,
        "close_at": period["close_at"], "close_prices": closing,
        "matching": config["matching"], "liquidity": "unmeasured",
    })
    write_json(output / "03_book.json", book)
    return book, risk, fills


def run(output):
    http = build_opener(ProxyHandler({}))
    with http.open(POLICY_URL, timeout=5) as response:
        state = json.load(response)
    policy = state["effective"] or state["draft"]
    historical.require(policy is not None and (policy["budget"], policy["currency"], policy["max_position_pct"]) ==
                       ("10000", "USD", "10"), "PORTAL_MVP_CONFIGURATION_CHANGED")
    output.mkdir(exist_ok=False)
    target, security = select_history(output, policy)
    book, risk, fills = price_replay(output, target, security, policy)
    ledger = historical.report_inputs(book, datetime.now(timezone.utc).isoformat())
    ledger["execution_assumptions"]["position_cap_pct"] = policy["max_position_pct"]
    ledger["execution_assumptions"]["peak_observed_position_pct"] = risk["observed_maximum"]["max_position_pct"]
    benchmarks = {}
    report = historical.build_report(ledger, benchmarks)
    write_json(output / "04_ledger_input.json", ledger)
    write_json(output / "04_report.json", report)
    write_json(output / "benchmarks.json", benchmarks)
    portal.verify(output, output / "portal")
    final = {"status": "PASS_HISTORICAL_MVP_REPLAY", "scope": "historical_research_only",
             "source_draft_id": policy.get("draft_id", policy["config_id"]),
             "source_policy_id": policy["config_id"], "source_policy_status": policy["status"],
             "target_id": target["target_id"],
             "ledger_id": book["events"][-1]["ledger_id"], "report_id": report["report_id"],
             "opening_nav": report["opening_nav"], "closing_nav": report["closing_nav"],
             "number_of_fills": fills, "risk": risk,
             "portal_receipt": "portal/portal_receipt.json"}
    write_json(output / "RESULT.json", final)
    print(json.dumps(final, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    output = parser.parse_args().output.resolve()
    if not output.is_relative_to(HERE):
        parser.error("Output must be in the integration directory")
    run(output)
