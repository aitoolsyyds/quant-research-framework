"""Replay held single-endpoint CCI values in the source's binary64 order."""

from datetime import date
from decimal import Decimal
from fractions import Fraction
from functools import reduce
import gzip
import json
from operator import add
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster, typed_quotes
from candle_full_dispatch import atomic_json
from price43_finite_cohort import prepare
from price74_prefix_cohort import SCOPE
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


CCI = "TALIB::CCI"
FIELDS = ("high", "low", "close")


def binary64_endpoint(typical):
    count = len(typical)
    mean = reduce(add, typical, 0.0) / count
    mad = reduce(add, (abs(p - mean) for p in typical), 0.0) / count
    delta = typical[-1] - mean
    limit = 1e-14 * abs(mean)
    divisor = 0.015 * mad
    return delta / divisor if abs(delta) > limit and abs(mad) > limit and divisor != 0.0 else 0.0


def exact_endpoint(typical):
    count = len(typical)
    mean = sum(typical) / count
    mad = sum(abs(p - mean) for p in typical) / count
    delta = typical[-1] - mean
    limit = Fraction(1e-14) * abs(mean)
    divisor = Fraction(0.015) * mad
    return delta / divisor if abs(delta) > limit and abs(mad) > limit and divisor else Fraction()


def proofs_for(path, digest, roster_cache, scope, scope_sha, days, manifest, length, definition):
    rec = read(path)
    assert hash_file(path) == digest and rec["scope_sha256"] == scope_sha
    if not rec["by_source"][CCI].get("HELD_INDEPENDENT_DISAGREEMENT", 0):
        return []
    raw = path.with_name("raw.jsonl.gz")
    assert hash_file(raw) == rec["raw_sha256"]
    if rec["period"] not in roster_cache:
        roster_cache[rec["period"]] = daily_price_roster(rec["period"])
    roster = roster_cache[rec["period"]]
    assert roster[1] == rec["roster_sha256"] == scope["months"][rec["period"]]["roster_sha256"]
    residents = roster[0][rec["offset"]:rec["offset"] + rec["securities"]]
    output = []
    with gzip.open(raw, "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            if row["source_id"] != CCI or row["state"] != "HELD_INDEPENDENT_DISAGREEMENT":
                continue
            native = int(row["security_id"].removeprefix("SHARADAR:"))
            session = date.fromisoformat(row["period_id"])
            assert native in residents and row["project_version"] == definition and row["component_id"] == "outReal"
            end = days.index(session)
            window = days[end - length + 1:end + 1]
            quotes = typed_quotes([native], window[0], window[-1], manifest, FIELDS)
            inputs = [[prepare(quotes[native, day], field) for field in FIELDS] for day in window]
            assert len(inputs) == length and all(None not in values for values in inputs)
            replay = binary64_endpoint([(h + l + c) / 3 for h, l, c in inputs])
            exact = exact_endpoint([sum(map(Fraction, values)) / 3 for values in inputs])
            observed = row["observed"][1]
            assert row["observed"][0] == "FINITE"
            expected = Fraction(Decimal(row["expected"]))
            assert abs(exact - expected) < Fraction(1, 10 ** 68)
            output.append({"receipt": str(path.relative_to(ROOT)), "receipt_sha256": digest,
                           "security_id": row["security_id"], "period_id": row["period_id"],
                           "component_id": row["component_id"], "source_id": CCI,
                           "observed": observed, "independent_decimal": row["expected"],
                           "binary64_replay": replay, "source_value_reproduced": observed == replay,
                           "absolute_error_vs_exact": float(abs(Fraction(observed) - exact)),
                           "window_first": window[0].isoformat(),
                           "source_row_ids": [str(quotes[native, day]["source_row_id"]) for day in window],
                           "acceptance": "HELD_ORIGINAL_ABSOLUTE_PLUS_RELATIVE_TOLERANCE"})
    assert len(output) == rec["by_source"][CCI]["HELD_INDEPENDENT_DISAGREEMENT"]
    return output


def read(path):
    return json.loads(path.read_bytes())


def main():
    scope, scope_sha = read(SCOPE), hash_file(SCOPE)
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == scope["snapshot_id"]
    spec = scope["sources"][CCI]
    route = WorkspaceRuntime().f.ROUTES[CCI]
    entry = route["source_entry"]
    assert route["project_version"] == spec["definition_version"]
    assert entry["container_bars"] == entry["parameters"]["optInTimePeriod"]
    source = entry["source_C"]
    assert hash_file(Path(source["path"])) == source["sha256"]
    jobs = {}
    for name in ("price35-finite-technical-progress.json", "price35-finite-technical-older-progress.json"):
        completed = read(ROOT / "runs" / name)["completed"]
        assert all(jobs.get(shard, digest) == digest for shard, digest in completed.items())
        jobs.update(completed)
    roster_cache, cases = {}, []
    days = sorted(pilot_inputs.calendar())
    for shard, digest in jobs.items():
        cases.extend(proofs_for(ROOT / "runs" / shard / "receipt.json", digest, roster_cache, scope,
                                scope_sha, days, manifest, entry["container_bars"], spec["definition_version"]))
    result = {"audited_shards": len(jobs), "scope_sha256": scope_sha, "snapshot_id": manifest["snapshot_id"],
              "source": source, "pending_cci_rows": len(cases),
              "binary64_reproduced": sum(row["source_value_reproduced"] for row in cases), "cases": cases}
    output = ROOT / "handoff/日频CCI差异数值复核.json"
    atomic_json(output, result)
    assert read(output) == result
    print({key: result[key] for key in ("audited_shards", "pending_cci_rows", "binary64_reproduced")})


if __name__ == "__main__":
    main()
