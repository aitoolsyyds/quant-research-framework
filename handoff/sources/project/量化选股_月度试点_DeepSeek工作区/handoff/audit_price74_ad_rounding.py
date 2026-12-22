"""Replay held AD and ADOSC endpoints with the frozen native operation order."""

from collections import defaultdict
from datetime import date
from decimal import Decimal
import gzip
import json
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from audit_price74_kvo_rounding import coefficients
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from price43_finite_cohort import prepare
from price74_prefix_cohort import SCOPE, pinned_routes
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


SOURCES = {"TALIB::AD", "TALIB::ADOSC"}
HOLD = "HELD_INDEPENDENT_DISAGREEMENT"


def replay(inputs, parameters):
    ad = 0.0
    line = []
    for h, l, close, volume in inputs:
        price_range = h - l
        if price_range > 0:
            ad += (((close - l) - (h - close)) / price_range) * volume
        line.append(ad)
    if not parameters:
        return line
    fast = coefficients(parameters["optInFastPeriod"])
    slow = coefficients(parameters["optInSlowPeriod"])
    fast_state = slow_state = line[0]
    output = [0.0]
    for ad in line[1:]:
        fast_state = fast[0] * ad + fast[1] * fast_state
        slow_state = slow[0] * ad + slow[1] * slow_state
        output.append(fast_state - slow_state)
    return output


def main():
    plan = json.loads(SCOPE.read_bytes())
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    routes = pinned_routes(WorkspaceRuntime(), plan)
    source_hashes = {}
    for sid in SOURCES:
        source = routes[sid]["accepted_route"]["source_entry"]["source_C"]
        assert hash_file(Path(source["path"])) == source["sha256"]
        source_hashes[sid] = source
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    grouped = defaultdict(list)
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        receipt = json.loads(path.read_bytes())
        expected = sum(receipt["by_source"][sid].get(HOLD, 0) for sid in SOURCES)
        if not expected:
            continue
        raw = path.with_name("raw.jsonl.gz")
        assert hash_file(raw) == receipt["raw_sha256"]
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            rows = [row for row in map(json.loads, (line for line in stream if HOLD in line))
                    if row["state"] == HOLD and row["source_id"] in SOURCES]
        assert len(rows) == expected
        for row in rows:
            native = int(row["security_id"].removeprefix("SHARADAR:"))
            grouped[native, row["source_id"]].append((shard, digest, row))
    assert sum(map(len, grouped.values())) == sum(progress["by_source"][sid].get(HOLD, 0) for sid in SOURCES)
    calendar = sorted(pilot_inputs.calendar())
    cases = []
    for (native, sid), rows in sorted(grouped.items()):
        spec = plan["sources"][sid]
        route = routes[sid]["accepted_route"]
        seed = date.fromisoformat(spec["registered_seed"])
        last = date.fromisoformat(max(row["period_id"] for _, _, row in rows))
        days = [day for day in calendar if seed <= day <= last]
        fields = route["source_entry"]["fields"]
        assert fields == ["high", "low", "close", "volume"]
        quotes = typed_quotes([native], seed, last, manifest, fields)
        inputs = [[prepare(quotes.get((native, day)), field) for field in fields] for day in days]
        assert all(None not in prices for prices in inputs)
        expected = dict(zip((day.isoformat() for day in days), replay(inputs, route["parameters"]), strict=True))
        for shard, digest, row in rows:
            assert row["project_version"] == spec["definition_version"] and row["seed_date"] == spec["registered_seed"]
            assert row["component_id"] == "outReal" and row["source_route_id"] == route["route_id"] and row["raw"] is None
            observed = Decimal(row["observed"])
            independent = Decimal(row["independent"])
            value = expected[row["period_id"]]
            cases.append({"security_id": row["security_id"], "source_id": sid, "period_id": row["period_id"],
                          "shard": shard, "receipt_sha256": digest, "seed_date": row["seed_date"],
                          "observed": row["observed"], "binary64_replay": repr(value),
                          "independent_decimal": row["independent"], "source_value_reproduced": repr(value) == row["observed"],
                          "absolute_error": str(abs(observed - independent))})
    reproduced = sum(row["source_value_reproduced"] for row in cases)
    result = {"snapshot_id": manifest["snapshot_id"], "scope_sha256": hash_file(SCOPE),
              "audited_shards": len(progress["completed"]), "held_rows": len(cases), "binary64_reproduced": reproduced,
              "source": source_hashes, "cases": cases}
    out = ROOT / "handoff/日频递归AD和ADOSC差异复核.json"
    atomic_json(out, result)
    assert json.loads(out.read_bytes()) == result
    print({"held_rows": len(cases), "binary64_reproduced": reproduced})


if __name__ == "__main__":
    main()
