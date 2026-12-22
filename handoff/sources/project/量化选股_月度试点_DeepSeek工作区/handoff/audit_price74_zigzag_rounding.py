"""Trace held ZIGZAG values at the frozen comparison boundary."""

from collections import defaultdict
from datetime import date
from fractions import Fraction
import gzip
import json
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from price43_finite_cohort import prepare
from price74_prefix_cohort import SCOPE, pinned_routes
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


ZIGZAG = "TALIB::ZIGZAG"
HELD = "HELD_INDEPENDENT_DISAGREEMENT"


def binary_replay(high, low, days, sensitivity, minimum):
    up, down = 1.0 + sensitivity / 100.0, 1.0 - sensitivity / 100.0
    pivot, trend, origin = low[0], -1, 0
    outputs, boundaries = {}, []
    for i, day in enumerate(days[1:], 1):
        factor, price = (up, high[i]) if trend == -1 else (down, low[i])
        rounded = pivot * factor
        reverse = price >= rounded if trend == -1 else price <= rounded
        gate_open = i - origin >= minimum
        if gate_open:
            exact = Fraction(pivot) * Fraction(factor)
            reverse_exact = Fraction(price) >= exact if trend == -1 else Fraction(price) <= exact
            if reverse != reverse_exact:
                boundaries.append({"period_id": day.isoformat(), "pivot": pivot, "price": price,
                                   "pivot_origin": days[origin].isoformat(), "threshold_binary64": rounded,
                                   "price_less_exact_threshold": str(Fraction(price) - exact),
                                   "comparison_binary64": reverse, "comparison_exact": reverse_exact})
        if gate_open and reverse:
            pivot, trend, origin = price, -trend, i
        elif trend == -1 and low[i] <= pivot:
            pivot, origin = low[i], i
        elif trend == 1 and high[i] >= pivot:
            pivot, origin = high[i], i
        outputs[day.isoformat()] = ((pivot, trend, origin), boundaries[-1]["period_id"] if boundaries else None)
    return outputs, boundaries


def main():
    plan = json.loads(SCOPE.read_bytes())
    spec = plan["sources"][ZIGZAG]
    runtime = WorkspaceRuntime()
    rec = pinned_routes(runtime, plan)[ZIGZAG]
    route = rec["accepted_route"]
    source = route["source_entry"]["source_C"]
    assert hash_file(Path(source["path"])) == source["sha256"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    selected = defaultdict(list)
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        receipt = json.loads(path.read_bytes())
        target = receipt["by_source"][ZIGZAG].get(HELD, 0)
        if not target:
            continue
        raw = path.with_name("raw.jsonl.gz")
        assert hash_file(raw) == receipt["raw_sha256"]
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            rows = [r for r in map(json.loads, (line for line in stream if ZIGZAG in line and HELD in line))
                    if r["source_id"] == ZIGZAG and r["state"] == HELD]
        assert len(rows) == target
        for row in rows:
            assert row["project_version"] == spec["definition_version"]
            assert row["seed_date"] == spec["registered_seed"] and row["source_route_id"] == route["route_id"]
            native = int(row["security_id"].removeprefix("SHARADAR:"))
            selected[native].append((shard, digest, row))
    assert sum(map(len, selected.values())) == progress["by_source"][ZIGZAG].get(HELD, 0)
    calendar = sorted(pilot_inputs.calendar())
    seed = date.fromisoformat(spec["registered_seed"])
    sensitivity, minimum = (route["parameters"][name] for name in ("optInSensitivity", "optInMinTrendLength"))
    results = []
    for native, rows in sorted(selected.items()):
        last = date.fromisoformat(max(row["period_id"] for _, _, row in rows))
        days = [day for day in calendar if seed <= day <= last]
        quotes = typed_quotes([native], seed, last, manifest, ("high", "low"))
        high, low = [[prepare(quotes.get((native, day)), field) for day in days] for field in ("high", "low")]
        assert None not in high and None not in low
        binary, boundaries = binary_replay(high, low, days, sensitivity, minimum)
        cases = []
        for shard, digest, row in rows:
            values, prior = binary[row["period_id"]]
            value = values[rec["outputs"].index(row["component_id"])]
            cases.append({"shard": shard, "receipt_sha256": digest, "period_id": row["period_id"],
                          "component_id": row["component_id"], "observed": row["observed"],
                          "independent_decimal": row["independent"], "frozen_order_replay": repr(value),
                          "source_value_reproduced": repr(value) == row["observed"],
                          "latest_prior_comparison_divergence": prior})
        results.append({"native": native, "threshold_cases": boundaries, "held_keys": cases})
    result = {"snapshot_id": manifest["snapshot_id"], "source": source, "project_version": spec["definition_version"],
              "scope_sha256": hash_file(SCOPE), "covered_shards": len(progress["completed"]),
              "held_keys": sum(map(len, selected.values())),
              "source_value_reproduced": sum(r["source_value_reproduced"] for item in results for r in item["held_keys"]),
              "held_with_prior_threshold_divergence": sum(bool(r["latest_prior_comparison_divergence"])
                                                          for item in results for r in item["held_keys"]),
              "by_security": results}
    path = ROOT / "handoff/日频递归ZIGZAG趋势边界复核.json"
    atomic_json(path, result)
    assert json.loads(path.read_bytes()) == result
    print({key: result[key] for key in ("covered_shards", "held_keys", "source_value_reproduced",
                                       "held_with_prior_threshold_divergence")})


if __name__ == "__main__":
    main()
