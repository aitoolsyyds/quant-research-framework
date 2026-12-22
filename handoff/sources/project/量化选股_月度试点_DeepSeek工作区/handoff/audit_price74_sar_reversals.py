"""Reproduce held SAR/SAREXT outputs and locate direction comparisons."""

from collections import defaultdict
from datetime import date
from decimal import Decimal, localcontext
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


SOURCES = {"TALIB::SAR", "TALIB::SAREXT"}
HELD = "HELD_INDEPENDENT_DISAGREEMENT"


def states(high, low, increment, maximum):
    up, down = high[1] - high[0], low[0] - low[1]
    long = not (down > 0 and down > up)
    level = low[0] if long else high[0]
    extreme = high[1] if long else low[1]
    last_high, last_low = high[1], low[1]
    rate = increment
    for hi, lo in zip(high[1:], low[1:], strict=True):
        before_long = long
        trigger = lo if long else hi
        margin = trigger - level
        reverses = trigger <= level if long else trigger >= level
        if reverses:
            long = not long
            level = min(extreme, last_low, lo) if long else max(extreme, last_high, hi)
            extreme, rate = (hi if long else lo), increment
        value = level
        if not reverses and (hi > extreme if long else lo < extreme):
            extreme = hi if long else lo
            rate = min(maximum, rate + increment)
        level += rate * (extreme - level)
        level = min(level, last_low, lo) if long else max(level, last_high, hi)
        yield value, long, before_long, reverses, margin
        last_high, last_low = hi, lo


def held_inputs(progress):
    grouped = defaultdict(list)
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        receipt = json.loads(path.read_bytes())
        expected = sum(receipt["by_source"][sid].get(HELD, 0) for sid in SOURCES)
        if not expected:
            continue
        raw = path.with_name("raw.jsonl.gz")
        assert hash_file(raw) == receipt["raw_sha256"]
        count = 0
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            for line in stream:
                if HELD not in line or "TALIB::SAR" not in line:
                    continue
                row = json.loads(line)
                if row["state"] != HELD or row["source_id"] not in SOURCES:
                    continue
                native = int(row["security_id"].removeprefix("SHARADAR:"))
                grouped[native].append((shard, digest, row))
                count += 1
        assert count == expected
    assert sum(map(len, grouped.values())) == sum(progress["by_source"][sid].get(HELD, 0) for sid in SOURCES)
    return grouped


def main():
    plan = json.loads(SCOPE.read_bytes())
    rt = WorkspaceRuntime()
    routes = pinned_routes(rt, plan)
    source_pins = {}
    for sid in SOURCES:
        accepted = routes[sid]["accepted_route"]
        source = accepted["source_entry"]["source_C"]
        assert hash_file(Path(source["path"])) == source["sha256"]
        assert accepted["primary_lane"] == "native_raw"
        source_pins[sid] = source
    standard = routes["TALIB::SAR"]["accepted_route"]["parameters"]
    extended = routes["TALIB::SAREXT"]["accepted_route"]["parameters"]
    inc, cap = standard["optInAcceleration"], standard["optInMaximum"]
    assert extended["optInStartValue"] == extended["optInOffsetOnReverse"] == 0
    for direction in ("Long", "Short"):
        assert extended[f"optInAccelerationInit{direction}"] == extended[f"optInAcceleration{direction}"] == inc
        assert extended[f"optInAccelerationMax{direction}"] == cap
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    grouped = held_inputs(progress)
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    seeds = {date.fromisoformat(plan["sources"][sid]["registered_seed"]) for sid in SOURCES}
    seed, = seeds
    grid = sorted(pilot_inputs.calendar())
    results = []
    for native, records in sorted(grouped.items()):
        end = date.fromisoformat(max(row["period_id"] for _, _, row in records))
        days = [d for d in grid if seed <= d <= end]
        quotes = typed_quotes([native], seed, end, manifest, ("high", "low"))
        high, low = [[prepare(quotes.get((native, d)), f) for d in days] for f in ("high", "low")]
        assert None not in high and None not in low
        binary = list(states(high, low, inc, cap))
        with localcontext() as context:
            context.prec = 80
            decimal = list(states(list(map(Decimal, high)), list(map(Decimal, low)), Decimal(inc), Decimal(cap)))
        matches, boundaries = {}, []
        for d, native_state, independent_state in zip(days[1:], binary, decimal, strict=True):
            if native_state[2] == independent_state[2] and native_state[3] != independent_state[3]:
                boundaries.append({"period_id": d.isoformat(), "direction_before": native_state[2],
                                   "reversal_binary64": native_state[3], "reversal_decimal": independent_state[3],
                                   "binary64_margin": repr(native_state[4]), "independent_margin": str(independent_state[4])})
            matches[d.isoformat()] = (native_state, independent_state, boundaries[-1]["period_id"] if boundaries else None)
        cases = []
        for shard, digest, row in records:
            sid = row["source_id"]
            assert row["seed_date"] == seed.isoformat() and row["project_version"] == plan["sources"][sid]["definition_version"]
            assert row["source_route_id"] == routes[sid]["accepted_route"]["route_id"]
            n, d, prior = matches[row["period_id"]]
            observed = n[0] if sid == "TALIB::SAR" or n[1] else -n[0]
            expected = d[0] if sid == "TALIB::SAR" or d[1] else d[0].copy_negate()
            cases.append({"shard": shard, "receipt_sha256": digest, "source_id": sid, "period_id": row["period_id"],
                          "component_id": row["component_id"], "source_value_reproduced": repr(observed) == row["observed"],
                          "independent_value_reproduced": expected == Decimal(row["independent"]),
                          "latest_prior_reversal_divergence": prior, "frozen_order_replay": repr(observed),
                          "original_source": row["observed"], "original_independent": row["independent"]})
        results.append({"native": native, "reversal_comparisons": boundaries, "held_keys": cases})
    cases = [row for item in results for row in item["held_keys"]]
    result = {"snapshot_id": manifest["snapshot_id"], "scope_sha256": hash_file(SCOPE), "sources": source_pins,
              "covered_shards": len(progress["completed"]), "held_keys": len(cases),
              "source_value_reproduced": sum(row["source_value_reproduced"] for row in cases),
              "independent_value_reproduced": sum(row["independent_value_reproduced"] for row in cases),
              "prior_reversal_divergence": sum(bool(row["latest_prior_reversal_divergence"]) for row in cases),
              "by_security": results}
    out = ROOT / "handoff/日频递归SAR与扩展SAR转向复核.json"
    atomic_json(out, result)
    assert json.loads(out.read_bytes()) == result
    print({key: result[key] for key in ("covered_shards", "held_keys", "source_value_reproduced",
                                       "independent_value_reproduced", "prior_reversal_divergence")})


if __name__ == "__main__":
    main()
