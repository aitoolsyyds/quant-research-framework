"""Replay frozen AssetGrowth targets through the project's historical 03 and 04."""
import argparse
import csv
from datetime import datetime, timezone
from decimal import Decimal
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
CONTROL = HERE.parents[2] / "V1.2中控联调"
WAVE2 = SELECTION / "wave2"
WAVE2_SHA = "82b445b16bcf9a1e78b3f1e4b53098a6ce6d52b9b251243d3bed2aa0d0f0051c"
SPECIAL = "SHARADAR:121393"
POLICY = "V1.2_BRPA_PUBLIC_COMMON_DO_NOT_TENDER_SELL_AT_NEXT_OPEN_V1"
EPSILON = Decimal("1e-12")
sys.path.insert(0, str(CONTROL))

from historical_03_to_04 import (
    MARKET, MARKET_SHA, SCOPE, build_report, checked_bytes, document, file_sha, load_book,
    market, persist, report_inputs, require, verify_rejections,
)
from historical_portfolio import hash_body


def reference(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_sha(path)}


def read(reference_data):
    return json.loads(checked_bytes(reference_data), parse_float=Decimal)


def prepare():
    wave2_path = WAVE2 / "RESULT.json"
    source = read({"path": str(wave2_path), "sha256": WAVE2_SHA})
    project = HERE.parents[4]
    artifacts = {
        str(project / item["path"]): {**item, "path": str(project / item["path"])}
        for item in source["actual_deliverables"]
    }
    overlay_ref = artifacts[str(WAVE2 / "run_001/label_overlay.json")]
    report_ref = artifacts[str(WAVE2 / "run_001/asset_growth_replay.json")]
    overlay = read(overlay_ref)
    research = read(report_ref)
    original = read(research["parent_inputs"])
    inputs = research["inputs"]
    require(source["status"] == "PASS" and overlay["policy_id"] == research["policy_id"] == POLICY
            and research["factor"] == "AssetGrowth" and research["initial_usd"] == 1000
            and overlay["status"] == "VALID_UNDER_EXPLICIT_RESEARCH_POLICY"
            and overlay["original_label_state"] == "action_unresolved"
            and overlay["original_label_return"] is None
            and overlay["policy"]["cash_conversion_election"] == "DO_NOT_ELECT_OR_TENDER_BEFORE_OR_AFTER_SALE"
            and overlay["adjusted_share_qty_multiplier"] == "1"
            and overlay["policy"]["cash_distribution_usd_per_snapshot_share"] == "0"
            and overlay["issuer_historical_redemptions"]["valuation_if_elected_at_window_exit"] is None
            and [(batch["period"], len(batch["weights"])) for batch in inputs] ==
                [("202104", 10), ("202105", 10), ("202106", 10)], "WAVE2_SCOPE_OR_POLICY_MISMATCH")

    quote_ref = original["quote_ref"]
    require(quote_ref == overlay["sources"]["quotes"]
            and original["label_refs"]["202104"] == overlay["sources"]["original_label"],
            "SUPPLEMENT_BASE_SNAPSHOT_MISMATCH")
    ids = {int(name.split(":")[1]) for batch in inputs for name in batch["weights"]}
    days = {datetime.fromisoformat(row[key]).date() for row in inputs for key in ("entry", "exit")}
    quotes = pq.read_table(BytesIO(checked_bytes(quote_ref)), use_threads=False, pre_buffer=False,
                           columns=["permaticker", "date", "ticker", "open", "zero_volume", "field_issue_mask"],
                           filters=[("permaticker", "in", sorted(ids)), ("date", "in", sorted(days))]).to_pylist()
    grid = {(f"SHARADAR:{row['permaticker']}", row["date"].isoformat()): row for row in quotes}
    require(len(grid) == len(quotes), "DUPLICATE_SOURCE_OPEN")

    def price_at(time, name):
        row = grid[name, time[:10]]
        price = Decimal(str(row["open"]))
        require(price.is_finite() and price > 0 and not row["zero_volume"]
                and row["field_issue_mask"] == 0, "SOURCE_OPEN_UNAVAILABLE")
        return price

    provenance = {
        "wave2_result": reference(wave2_path), "wave2_replay": report_ref, "supplement": overlay_ref,
        "frozen_parent_replay": research["parent_inputs"], "frozen_labels": original["label_refs"],
        "target_refs": research["target_refs"], "quote_snapshot": quote_ref,
        "supplement_scope": {"policy_id": POLICY, "security_id": SPECIAL,
                             "period_id": "202104", "horizon_id": "1m"},
    }
    report_sha = document(provenance)[1]
    packet = {
        "config": dict(scope=SCOPE, account_id="v12-research-assetgrowth-001", currency="USD",
                       starting_cash="1000.00", fee_bps=10, max_positions=10,
                       matching="modeled_complete_fill_at_observed_open",
                       price_basis="vendor_split_normalized", effective_at=inputs[0]["decision"]),
        "periods": [], "source_bindings": quote_ref,
        "research_report_sha256": report_sha, "label_bindings": provenance,
    }
    previous = set()
    supplements_used = 0
    open_rows_used = set()
    for batch, target_ref, parent_batch in zip(
            inputs, research["target_refs"], original["inputs"]["AssetGrowth"], strict=True):
        period = batch["period"]
        path = SELECTION / "moderator_score_reproduction" / f"AssetGrowth-{period}.json"
        target = read({**target_ref, "path": str(path)})
        body = target["target"]
        weights = {row["security_id"]: Decimal(row["target_weight"]) for row in body["positions"]}
        entry, exit_at = batch["entry"], batch["exit"]
        require(target["target_id"] == batch["target_id"] == parent_batch["target_id"] == hash_body(body)
                and target_ref["sha256"] == batch["target_file_sha256"]
                and body["period_id"] == period and body["factor_id"] == "AssetGrowth"
                and batch["decision"] == body["decision_at"] < entry == body["earliest_execution_at"]
                and entry < exit_at and weights == batch["weights"] == parent_batch["weights"],
                "FROZEN_ASSET_GROWTH_TARGET_MISMATCH")
        names = set(weights)
        opening = {name: str(price_at(entry, name)) for name in sorted(names | previous)}
        ending = {name: str(price_at(exit_at, name)) for name in sorted(names)}
        open_rows_used.update((entry[:10], name) for name in opening)
        open_rows_used.update((exit_at[:10], name) for name in ending)
        read_labels = csv.DictReader(StringIO(checked_bytes(original["label_refs"][period]).decode()))
        records = [row for row in read_labels if row["horizon_id"] == "1m" and row["security_id"] in names]
        labels = {row["security_id"]: row for row in records}
        require(len(records) == len(labels) == len(names), "FROZEN_LABEL_MISSING_OR_DUPLICATED")

        cash_per_unit = {}
        for name in sorted(names):
            row = labels[name]
            require(row["period_id"] == period and row["return_unit"] == "decimal"
                    and row["signal_available_at"].replace(" ", "T") == body["decision_at"]
                    and row["expected_entry_at"].replace(" ", "T") == entry
                    and row["expected_exit_at"].replace(" ", "T") == exit_at,
                    "TARGET_AND_LABEL_WINDOW_MISMATCH")
            mark = Decimal(ending[name]) / Decimal(opening[name])
            cash_yield = batch["cash_yields"][name]
            require(abs(mark - batch["marks"][name]) < EPSILON and cash_yield >= 0,
                    "WAVE2_AND_FROZEN_PRICE_MISMATCH")
            if (period, name) == ("202104", SPECIAL):
                require(row["label_status"] == "action_unresolved" and row["forward_return"] == ""
                        and overlay["security_id"] == name and overlay["period_id"] == period
                        and overlay["horizon_id"] == "1m" and overlay["entry_at"] == entry
                        and overlay["exit_at"] == exit_at and overlay["signal_available_at"] == body["decision_at"]
                        and name not in parent_batch["marks"] and name not in parent_batch["cash_yields"]
                        and [endpoint["exact_effective_ticker"] for endpoint in overlay["endpoints"]]
                            == ["BRPA", "NRXP"]
                        and [endpoint["vendor_snapshot_ticker"] for endpoint in overlay["endpoints"]]
                            == [grid[name, entry[:10]]["ticker"], grid[name, exit_at[:10]]["ticker"]]
                        and [Decimal(endpoint["split_adjusted_open"]) for endpoint in overlay["endpoints"]]
                            == [Decimal(opening[name]), Decimal(ending[name])]
                        and cash_yield == 0, "INVALID_BRPA_SUPPLEMENT_BINDING")
                expected = Decimal(overlay["forward_return"])
                supplements_used += 1
            else:
                require(row["label_status"] == "valid" and row["entry_at"].replace(" ", "T") == entry
                        and row["exit_at"].replace(" ", "T") == exit_at
                        and batch["marks"][name] == parent_batch["marks"][name]
                        and cash_yield == parent_batch["cash_yields"][name], "UNRESOLVED_FROZEN_LABEL")
                expected = Decimal(row["forward_return"])
            require(abs(mark + cash_yield - 1 - expected) < EPSILON, "OPEN_AND_CASH_RECONCILIATION_FAILED")
            cash_per_unit[name] = str(Decimal(opening[name]) * cash_yield)
        strategy = body["strategy_id"]
        require(packet["config"].get("strategy_id", strategy) == strategy, "MIXED_STRATEGY")
        packet["config"]["strategy_id"] = strategy
        quote_sha = quote_ref["sha256"]
        packet["periods"].append({
            "target": target, "open_at": entry, "close_at": exit_at, "open_prices": opening,
            "close_prices": ending, "cash_per_unit": cash_per_unit,
            "open_ref": hash_body([quote_sha, entry, opening]),
            "close_ref": hash_body([quote_sha, exit_at, ending, report_sha]),
        })
        previous = names
    comparison, = [row for row in research["scenarios"] if row["cost_bps_one_way"] == 10]
    require(file_sha(MARKET) == MARKET_SHA, "FROZEN_MARKET_BASELINE_MISMATCH")
    available_at = max(datetime.fromisoformat(source["completed_at"]),
                       datetime.fromtimestamp(MARKET.stat().st_mtime, timezone.utc)).astimezone(
                           timezone.utc).isoformat()
    return packet, available_at, comparison["terminal_nav"], len(open_rows_used)


def save(path, payload):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, allow_nan=False, indent=2)
        handle.write("\n")


def main(output):
    require(output.resolve().parent == HERE, "WAVE3_OUTPUT_MUST_STAY_ISOLATED")
    packet, available_at, comparison_nav, quote_rows = prepare()
    output.mkdir(exist_ok=False)
    path = output / "ledger.sqlite3"
    persisted = persist(path, packet)
    book = load_book(path, persisted["run_id"])
    require(persisted == book == persist(path, packet), "REOPEN_OR_IDEMPOTENCY_FAILED")
    rejections = verify_rejections(output, packet)

    ledger = report_inputs(book, available_at)
    baselines = market(available_at)
    report = build_report(ledger, baselines)
    require(report["benchmarks"]["market"]["status"] == "comparable"
            and report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing",
            "BENCHMARK_STATUS_WRONG")
    for filename, data in {
        "03_packet.json": packet, "03_book.json": book, "04_ledger_input.json": ledger,
        "04_report.json": report, "benchmarks.json": baselines,
        "adapter_receipt.json": {
            "status": "PASS_NATIVE_03_AND_04_HISTORICAL_INTEGRATION", "scope": SCOPE,
            "matched_exact_open_keys": quote_rows, "frozen_label_rows": 29, "supplement_rows": 1,
            "rejected_cases": rejections, "scientific_overlay_bound_separately": True,
            "reopen_and_identical_resubmission": True,
            "ledger_sha256": file_sha(path), "report_id": report["report_id"],
            "comparison_wave2_unrounded_nav": str(comparison_nav),
            "native_vs_wave2_unrounded_nav_difference": str(Decimal(report["closing_nav"]) - comparison_nav),
        },
    }.items():
        save(output / filename, data)
    print(f"AssetGrowth research replay: closing NAV {report['closing_nav']}, "
          f"net {report['net_return_pct']}%, fees {report['fees']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    main(parser.parse_args().output)
