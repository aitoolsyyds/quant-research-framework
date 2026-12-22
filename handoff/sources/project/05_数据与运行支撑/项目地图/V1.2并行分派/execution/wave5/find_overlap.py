"""Search all eligible frozen validation windows without using P&L to choose a fixture."""
import argparse
from collections import Counter
import csv
from decimal import Decimal
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
sys.path[:0] = [str(LANES / "selection"), str(HERE.parent / "wave4")]
import selection
from diagnostics import REPORT, REPORT_MANIFEST_SHA
from historical_netting import SCOPE, hash_body, utc, write
from historical_portfolio import events_for

EPS = Decimal("1e-10")


def positions(envelope):
    return {row["security_id"] for row in envelope["target"]["positions"]}


def files(scan):
    receipt = selection.read_json(scan / "scan_receipt.json")
    raw = (scan / "targets.json").read_bytes()
    selection.require(selection.digest(raw) == receipt["targets_sha256"], "SCAN_TARGET_BINDING_MISMATCH")
    return {(row["receipt"]["factor_id"], row["receipt"]["period_id"]): row["envelope"] for row in json.loads(raw)}


def labels_for(period, refs, target_ids):
    ref, = [value for path, value in refs.items() if path.endswith(f"/{period}/labels.csv")]
    raw = selection.checked_bytes(ref)
    rows = {}
    for row in csv.DictReader(StringIO(raw.decode())):
        key = row["security_id"]
        if row["horizon_id"] == "1m" and key in target_ids:
            selection.require(key not in rows and row["period_id"] == period and row["return_unit"] == "decimal",
                              "DUPLICATE_OR_UNBOUND_ONE_MONTH_LABEL")
            rows[key] = row
    return rows, ref


def quote_grid(targets, labels, quote_ref):
    names = sorted({int(name.split(":")[1]) for target in targets.values() for name in positions(target)})
    dates = sorted({utc(target["target"]["earliest_execution_at"]).date() for target in targets.values()}
                   | {utc(row["expected_exit_at"]).date() for group in labels.values() for row in group.values()
                      if row["expected_exit_at"]})
    quotes = pq.read_table(BytesIO(selection.checked_bytes(quote_ref)), use_threads=False, pre_buffer=False,
                           columns=["permaticker", "date", "open", "zero_volume"],
                           filters=[("permaticker", "in", names), ("date", "in", dates)]).to_pylist()
    grid = {(f"SHARADAR:{row['permaticker']}", row["date"].isoformat()): row for row in quotes}
    selection.require(len(quotes) == len(grid), "DUPLICATE_FROZEN_QUOTE")
    return grid


def checked_price(grid, name, time):
    date = utc(time).date().isoformat()
    record = grid.get((name, date))
    selection.require(record is not None and record["zero_volume"] is False, "OPEN_MISSING_OR_ZERO_VOLUME:" + name)
    price = Decimal(str(record["open"]))
    selection.require(price.is_finite() and price > 0, "OPEN_INVALID:" + name)
    return price


def make_packet(factor, months, targets, labels, label_refs, quote_ref, grid, plan, opens_by_period):
    seed = plan["initial_usd_per_strategy"]
    first = targets[factor, months[0]]["target"]
    config = {"scope": SCOPE, "account_id": f"v12-coverage-{factor}-{months[0]}", "strategy_id": first["strategy_id"],
              "currency": "USD", "starting_cash": seed, "fee_bps": plan["one_way_fee_bps"], "max_positions": 10,
              "matching": "modeled_complete_fill_at_observed_open", "price_basis": "vendor_split_normalized",
              "effective_at": first["decision_at"]}
    binding = {"frozen_labels": {month: label_refs[month] for month in months},
               "target_hashes": {month: targets[factor, month]["target_id"] for month in months}}
    ref_id = hash_body(binding)
    packet = {"config": config, "source_bindings": quote_ref, "research_report_sha256": ref_id,
              "label_bindings": binding, "periods": []}
    prior_names = set()
    for month in months:
        envelope = targets[factor, month]
        target, names = envelope["target"], positions(envelope)
        start, end = opens_by_period[month]
        selection.require(len(names) == 10 and utc(target["earliest_execution_at"]) == utc(start), "TARGET_OPEN_MISMATCH")
        opened, ended, cash = {}, {}, {}
        for name in sorted(names | prior_names):
            opened[name] = str(checked_price(grid, name, start))
        for name in sorted(names):
            row = labels[month].get(name)
            selection.require(row is not None, "LABEL_MISSING:" + name)
            selection.require(row["label_status"] == "valid", "LABEL_STATUS:" + row["label_status"] + ":" + name)
            selection.require(utc(row["signal_available_at"]) == utc(target["decision_at"])
                              and utc(row["expected_entry_at"]) == utc(row["entry_at"]) == utc(start)
                              and utc(row["expected_exit_at"]) == utc(row["exit_at"]) == utc(end)
                              and utc(target["decision_at"]) < utc(start) < utc(end), "LABEL_CLOCK_MISMATCH:" + name)
            exit_price = checked_price(grid, name, end)
            entry = Decimal(opened[name])
            residual = Decimal(1) + Decimal(row["forward_return"]) - exit_price / entry
            selection.require(residual.is_finite() and residual >= -EPS, "UNSUPPORTED_LABEL_CASH_DECOMPOSITION:" + name)
            cash[name] = str(Decimal(0) if abs(residual) <= EPS else entry * residual)
            ended[name] = str(exit_price)
        packet["periods"].append({
            "target": envelope, "open_at": start, "close_at": end, "open_prices": opened, "close_prices": ended,
            "cash_per_unit": cash, "open_ref": hash_body([quote_ref["sha256"], start, opened]),
            "close_ref": hash_body([quote_ref["sha256"], end, ended, ref_id]),
        })
        prior_names = names
    return packet


def matching_orders(events_by_factor):
    first, second = events_by_factor.values()
    matches = []
    for left, right in zip(first, second, strict=True):
        selection.require((left["as_of"], left["kind"]) == (right["as_of"], right["kind"]), "ORDER_CLOCK_MISMATCH")
        left_rows = {item["security_id"]: item for item in left.get("fills", [])}
        right_rows = {item["security_id"]: item for item in right.get("fills", [])}
        for name in sorted(left_rows.keys() & right_rows.keys()):
            a, b = left_rows[name], right_rows[name]
            matches.append({"at": left["as_of"], "kind": left["kind"], "security_id": name,
                            "sides": {key: raw["side"] for key, raw in zip(events_by_factor, (a, b))},
                            "direction": "same" if a["side"] == b["side"] else "opposite"})
    return matches


def run(scan, output):
    plan = selection.read_json(HERE / "scan_plan.json")
    factors = plan["factors"]
    targets = files(scan)
    contract, _, sessions, _, _ = selection.load_source()
    months = sorted({key[1] for key in targets})
    manifest = REPORT / "source_manifest.json"
    selection.require(selection.file_sha(manifest) == REPORT_MANIFEST_SHA, "LABEL_MANIFEST_MISMATCH")
    refs = {item["path"]: item for item in selection.read_json(manifest)["C_consumed_outputs"]}
    quote_ref = contract["inputs"]["quotes"]
    selection.require(quote_ref["sha256"] == "f82a4727b8366b9b51b83dffac85637e2b8d7d20dd2bd1408017a7870c0390d3",
                      "UNAPPROVED_QUOTE_SNAPSHOT")
    labels, label_refs, opens = {}, {}, {}
    first_by_month = {}
    for _, opening, _ in sessions:
        first_by_month.setdefault(opening.strftime("%Y%m"), opening)
    ordered_sessions = sorted(first_by_month.values())
    for month in months:
        these = {factor: targets[factor, month] for factor in factors}
        start = these[factors[0]]["target"]["earliest_execution_at"]
        end = ordered_sessions[ordered_sessions.index(utc(start)) + 1].isoformat()
        opens[month] = start, end
        labels[month], label_refs[month] = labels_for(month, refs, set.union(*(positions(v) for v in these.values())))
    quotes = quote_grid(targets, labels, quote_ref)
    observations, candidates = [], []
    for i in range(len(months) - plan["months_per_window"] + 1):
        window = months[i:i + plan["months_per_window"]]
        first, last = opens[window[0]][0], opens[window[-1]][1]
        item = {"score_months": window, "from": first, "to": last}
        observations.append(item)
        if window == plan["excluded_pilot_score_months"]:
            item["state"] = "EXCLUDED_BASELINE_ALREADY_REPLAYED"
            continue
        earliest, latest = plan["calendar_year_limits"]
        if not earliest <= first[:10] <= last[:10] <= latest:
            item["state"] = "EXECUTION_OUTSIDE_VALIDATION_CALENDAR"
            continue
        packets, events, problems = {}, {}, {}
        for factor in factors:
            try:
                packet = make_packet(factor, window, targets, labels, label_refs, quote_ref, quotes, plan, opens)
                packets[factor] = packet
                events[factor] = events_for(packet)
            except (ValueError, KeyError, ArithmeticError) as error:
                problems[factor] = str(error)
        if problems:
            item.update(state="INPUTS_OR_NATIVE_SIZING_BLOCKED", reasons=problems)
            continue
        shared = matching_orders(events)
        item.update(state="COMPLETE", match_counts=dict(Counter(row["direction"] for row in shared)), matches=shared)
        if shared:
            candidates.append((any(row["direction"] == "opposite" for row in shared), item, packets))
    choice = next((row for row in candidates if row[0]), candidates[0] if candidates else None)
    output.mkdir()
    chosen = choice[1] if choice else None
    result = {
        "scan_scope": plan, "windows": observations, "by_state": dict(Counter(row["state"] for row in observations)),
        "complete_with_overlap": len(candidates), "complete_with_opposite": sum(row[0] for row in candidates),
        "chosen": chosen, "quote_ref": quote_ref, "label_manifest_sha256": REPORT_MANIFEST_SHA,
        "targets_sha256": selection.file_sha(scan / "targets.json"), "quote_records_filtered": len(quotes),
    }
    write(output / "coverage.json", result)
    if choice:
        for name, packet in choice[2].items():
            write(output / (name + "_packet.json"), packet)
    return {"counts": result["by_state"], "opposite_windows": result["complete_with_opposite"], "chosen": chosen}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scan", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    output = args.out.resolve()
    selection.require(output.is_relative_to(HERE) and output != HERE, "OUTPUT_MUST_BE_IN_WAVE5")
    print(json.dumps(run(args.scan, output), ensure_ascii=False))
