"""Read back the independently verified BetaTailRisk buckets without recalculation."""

from collections import Counter

from audit_dynamic34_reference import HANDOFF, INDEX, RUNS, load, pin
from audit_first_fiscal_reuse import hash_file, to_time
from candle_full_dispatch import atomic_json
from firmage_cohort import rosters
from fractions import Fraction
import json
import math


def main():
    previous = HANDOFF / "历史研发两项Section总对账.json"
    assert load(previous)["coverage_keys"] == 48000
    source = "OSAP:2026.10:BetaTailRisk"
    record, = [r for r in load(INDEX)["components_and_reuse_axes"] if r["source_id"] == source]
    stocks, pins, _, _ = rosters()
    population = {(n, f"{month // 100:04d}-{month % 100:02d}"): t
                  for n, dates in stocks.items() for month, t in dates.items()}
    directory = RUNS / "beta-tail-cohort-202101-2512"
    all_states, exact_states = Counter(), Counter()
    seen, dependencies = set(), {}
    for i in range(64):
        name = f"bucket-{i:02d}"
        folder = directory / name
        file = folder / "receipt.json"
        receipt = load(file)
        raw = folder / "raw.jsonl"
        assert receipt["sha256"] == hash_file(raw)
        assert receipt["roster_hashes"] == {str(k): v for k, v in pins.items()}
        counts = Counter()
        with raw.open(encoding="utf-8") as stream:
            for row in map(json.loads, stream):
                key = row["permaticker"], row["month"]
                assert key[0] % 64 == i and key not in seen
                assert row["source_id"] == source and row["definition_version"] == record["current_version"]
                assert to_time(row["decision_at"]) == population[key]
                latest = to_time(row.get("latest_required_assumed_at"))
                assert latest is None or latest <= population[key]
                assert row["actual_published_at"] is row["actual_available_at"] is None
                status = row["status"]
                counts[status] += 1
                counts["reused" if "prior_decision_at" in row else "new"] += 1
                if status == "FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT":
                    assert row["valid_pairs"] >= 72 and math.isfinite(row["value"])
                    assert float(Fraction(row["exact_beta"])) == row["value"]
                    exact_states["FINITE"] += 1
                elif status == "NATIVE_LT72_VALID_PAIRS":
                    assert row["value"] is None and row.get("valid_pairs", 0) < 72
                    exact_states["SOURCE_NULL"] += 1
                else:
                    assert status == "HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER" and row["value"] is None
                    exact_states["HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER"] += 1
                seen.add(key)
        assert dict(counts) == receipt["counts"] and receipt["keys"] == counts["reused"] + counts["new"]
        all_states.update(counts)
        dependencies[name] = {"receipt": pin(file), "raw": pin(raw)}
    assert seen == population.keys() and len(seen) == exact_states.total() == 24000
    assert load(directory / "summary.json")["counts"] == all_states
    result = {"source_id": source, "components": 1, "coverage_keys": len(seen), "states": exact_states,
              "reused": all_states["reused"], "independently_checked_new": all_states["new"],
              "buckets": dependencies, "prior_section": pin(previous), "actual_historical_publication_verified": False}
    out = HANDOFF / "尾部BetaSection总对账.json"
    atomic_json(out, result)
    assert load(out) == result
    print({key: result[key] for key in ("coverage_keys", "states", "reused", "independently_checked_new")})


if __name__ == "__main__":
    main()
