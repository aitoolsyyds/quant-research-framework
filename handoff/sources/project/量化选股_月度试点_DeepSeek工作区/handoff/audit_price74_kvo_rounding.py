"""Trace held KVO values through the frozen centered recurrence for diagnosis."""

from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from fractions import Fraction
import gzip
import json
from math import fsum
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from price35_window_cohort import equivalent
from price43_finite_cohort import prepare
from price74_prefix_cohort import SCOPE, pinned_routes
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


KVO = "TALIB::KVO"
HELD = "HELD_INDEPENDENT_DISAGREEMENT"


def compare(left, right):
    return (left > right) - (left < right)


def coefficients(length):
    beta = (length - 1) / (length + 1)
    alpha = 1.0 - beta
    return alpha, 1.0 - alpha if beta < 0.5 else beta


def replay(inputs, dates, source, *, use_exact_comparisons=False):
    fields = source["source_entry"]["fields"]
    params = source["parameters"]
    fast = coefficients(params["optInFastPeriod"])
    slow = coefficients(params["optInSlowPeriod"])
    trigger = coefficients(params["optInSignalPeriod"])
    by_field = dict(zip(fields, zip(*inputs, strict=True), strict=True))
    anchor = by_field["close"][0]
    output, branch_differences = {}, []
    last_sum = last_exact = last_range = None
    last_trend = 1
    cm = fast_state = slow_state = signal = 0.0
    for index, (day, (high, low, close, volume)) in enumerate(zip(dates, inputs, strict=True)):
        exact_sum = sum(map(Fraction, (high, low, close)))
        h, l, c = (fsum((x, -anchor)) for x in (high, low, close))
        current, width = (h + l) + c, h - l
        if index:
            precise_order = compare(exact_sum, last_exact)
            rounded_order = compare(current, last_sum)
            if precise_order != rounded_order:
                branch_differences.append({"day": day.isoformat(),
                                           "exact_difference": str(exact_sum - last_exact),
                                           "binary64_difference": repr(current - last_sum),
                                           "exact_comparison": precise_order, "binary64_comparison": rounded_order})
            order = precise_order if use_exact_comparisons else rounded_order
            trend = order or last_trend
            cm = last_range + width if index == 1 or trend != last_trend else cm + width
            force = volume * abs(2.0 * (width / cm) - 1.0) * 100.0 * trend if cm else 0.0
            if index == 1:
                fast_state = slow_state = force
            else:
                fast_state = fast[0] * force + fast[1] * fast_state
                slow_state = slow[0] * force + slow[1] * slow_state
            value = fast_state - slow_state
            signal = trigger[0] * value + trigger[1] * signal
            if index >= source["source_entry"]["lookback"]:
                output[day.isoformat()] = (dict(zip(source["outputs"], (value, signal), strict=True)),
                                          branch_differences[-1]["day"] if branch_differences else None)
            last_trend = trend
        last_sum, last_exact, last_range = current, exact_sum, width
    return output, branch_differences


def held_rows(progress, spec):
    grouped = defaultdict(list)
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        rec = json.loads(path.read_bytes())
        expected = rec["by_source"][KVO].get(HELD, 0)
        if not expected:
            continue
        raw = path.with_name("raw.jsonl.gz")
        assert hash_file(raw) == rec["raw_sha256"]
        count = 0
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            for line in stream:
                if HELD not in line or KVO not in line:
                    continue
                row = json.loads(line)
                if row["source_id"] != KVO or row["state"] != HELD:
                    continue
                assert row["project_version"] == spec["definition_version"]
                assert row["seed_date"] == spec["registered_seed"] and row["raw"] is None
                native = int(row["security_id"].removeprefix("SHARADAR:"))
                grouped[native].append((shard, row))
                count += 1
        assert count == expected
    assert sum(map(len, grouped.values())) == progress["by_source"][KVO].get(HELD, 0)
    return grouped


def main():
    plan = json.loads(SCOPE.read_bytes())
    spec = plan["sources"][KVO]
    route = pinned_routes(WorkspaceRuntime(), plan)[KVO]["accepted_route"]
    source = route["source_entry"]["source_C"]
    assert hash_file(Path(source["path"])) == source["sha256"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    affected = held_rows(progress, spec)
    first = date.fromisoformat(spec["registered_seed"])
    calendar = sorted(pilot_inputs.calendar())
    fields = route["source_entry"]["fields"]
    results, totals = [], Counter()
    for native, records in sorted(affected.items()):
        last = date.fromisoformat(max(row["period_id"] for _, row in records))
        days = [day for day in calendar if first <= day <= last]
        quotes = typed_quotes([native], first, last, manifest, fields)
        inputs = [[prepare(quotes.get((native, day)), field) for field in fields] for day in days]
        assert all(None not in values for values in inputs)
        binary, branches = replay(inputs, days, route)
        exact_comparison, _ = replay(inputs, days, route, use_exact_comparisons=True)
        by_key = []
        for shard, row in records:
            assert row["source_route_id"] == route["route_id"]
            values, prior_branch = binary[row["period_id"]]
            observed, expected = row["observed"], row["independent"]
            value = values[row["component_id"]]
            reproduced = repr(value) == observed
            exact_comparison_value = exact_comparison[row["period_id"]][0][row["component_id"]]
            comparison_accounts = equivalent(exact_comparison_value, Decimal(expected))
            if comparison_accounts:
                totals["within_original_tolerance_with_exact_comparisons_only"] += 1
            totals["exact_source_replay" if reproduced else "replay_did_not_match"] += 1
            if prior_branch is not None:
                totals["prior_comparison_divergence_observed"] += 1
            by_key.append({"shard": shard, "receipt_sha256": progress["completed"][shard],
                           "period_id": row["period_id"], "component_id": row["component_id"],
                           "observed": observed, "frozen_order_replay": repr(value),
                           "independent_decimal": expected, "latest_prior_comparison_divergence": prior_branch,
                           "exact_comparison_counterfactual": repr(exact_comparison_value),
                           "within_original_tolerance_with_exact_comparisons_only": comparison_accounts,
                           "source_value_reproduced": reproduced})
        results.append({"native": native, "comparison_branch_differences": branches, "held_keys": by_key})
    report = {"status": "DIAGNOSTIC_ONLY_PENDING_ADJUDICATION", "snapshot_id": manifest["snapshot_id"],
              "shards_seen": len(progress["completed"]), "scope_sha256": hash_file(SCOPE),
              "project_version": route["project_version"], "route_id": route["route_id"],
              "source": source, "by_security": results, "counts": totals}
    path = ROOT / "handoff/日频递归KVO价格和比较差异诊断.json"
    atomic_json(path, report)
    assert json.loads(path.read_bytes()) == report
    print({"securities": len(results), "held_rows": sum(map(len, affected.values())), "counts": totals})


if __name__ == "__main__":
    main()
