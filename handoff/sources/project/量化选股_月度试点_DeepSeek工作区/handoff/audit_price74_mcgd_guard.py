"""Additive corrections for MCGD keys held by the old Decimal verifier."""

from collections import Counter, defaultdict
from datetime import date
import gzip
import json
from math import isfinite
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from mcgd_frozen_reference import independent_after_decimal_failure
from price35_window_cohort import equivalent
from price43_finite_cohort import prepare
from price74_prefix_cohort import SCOPE, pinned_routes, technical_series
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


MCGD = "TALIB::MCGD"
ERROR = "HELD_REFERENCE_OR_KERNEL_ERROR"


def collect_error_rows(progress, scope_hash):
    by_native = defaultdict(list)
    for shard, sha in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == sha
        receipt = json.loads(path.read_bytes())
        assert receipt["scope_sha256"] == scope_hash
        expected = receipt["by_source"][MCGD].get(ERROR, 0)
        if not expected:
            continue
        raw = path.with_name("raw.jsonl.gz")
        assert hash_file(raw) == receipt["raw_sha256"]
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            rows = [row for row in map(json.loads, (line for line in stream if ERROR in line))
                    if row["state"] == ERROR and row["source_id"] == MCGD]
        assert len(rows) == expected
        for row in rows:
            native = int(row["security_id"].removeprefix("SHARADAR:"))
            by_native[native].append((shard, sha, row))
    assert sum(map(len, by_native.values())) == progress["by_source"][MCGD].get(ERROR, 0)
    return by_native


def adjudicate(progress, scope, runtime, rec):
    scope_hash = hash_file(SCOPE)
    route = rec["accepted_route"]
    spec = scope["sources"][MCGD]
    frozen = route["source_entry"]["source_C"]
    assert hash_file(Path(frozen["path"])) == frozen["sha256"]
    manifest = pilot_inputs.store_manifest()
    assert scope["snapshot_id"] == manifest["snapshot_id"]
    sources = collect_error_rows(progress, scope_hash)
    source_seed = date.fromisoformat(spec["registered_seed"])
    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    length = route["parameters"]["optInTimePeriod"]
    proofs, held, corrected_shards = [], [], Counter()
    binary_matches = 0
    for native, rows in sorted(sources.items()):
        verifiable = []
        for shard, digest, row in rows:
            kind = row.get("reason", "").partition(":")[0]
            if kind in {"DivisionByZero", "InvalidOperation", "Overflow", "Underflow"}:
                verifiable.append((shard, digest, row))
            else:
                held.append({"shard": shard, "key": [row["security_id"], row["period_id"], "outReal"],
                             "why": "ORIGINAL_ERROR_NOT_DECIMAL_ARITHMETIC"})
        if not verifiable:
            continue
        rows = verifiable
        assert all(row["seed_date"] == spec["registered_seed"] for _, _, row in rows)
        assert all(row["component_id"] == "outReal" and row["source_route_id"] == route["route_id"]
                   and row["project_version"] == spec["definition_version"] and row["raw"] is None for _, _, row in rows)
        end = date.fromisoformat(max(row["period_id"] for _, _, row in rows))
        days = grid[grid.index(source_seed):grid.index(end) + 1]
        positions = {day.isoformat(): i for i, day in enumerate(days)}
        quoted = typed_quotes([native], source_seed, end, manifest, ("close",))
        values = [prepare(quoted.get((native, day)), "close") for day in days]
        if None in values:
            held.extend({"shard": shard, "key": [row["security_id"], row["period_id"], "outReal"],
                         "why": "MISSING_FROZEN_PREFIX_QUOTE"} for shard, _, row in rows)
            continue
        assert all(quoted[native, day]["source_row_id"] is not None
                   and quoted[native, day]["bar_close_at"] == cal[day][1]
                   and quoted[native, day]["available_at"] == ready[day] for day in days)
        relevant = sorted({positions[row["period_id"]] for _, _, row in rows})
        expected, failure, binary = independent_after_decimal_failure(values, length, relevant)
        observed = technical_series(runtime, rec, {"close": values}, relevant)
        first_hold = next((days[i].isoformat() for i, (_, count) in enumerate(binary) if count), None)
        count = 0
        adjudicated = []
        for shard, digest, row in rows:
            index = positions[row["period_id"]]
            value = observed[index][0]
            exact = expected[index][0]
            assert row["signal_available_at"] == ready[days[index]].isoformat()
            matches = isfinite(value) and value == binary[index][0]
            binary_matches += matches
            if index >= failure:
                held.append({"shard": shard, "receipt_sha256": digest,
                             "key": [row["security_id"], row["period_id"], "outReal"],
                             "source_output": value if isfinite(value) else None,
                             "frozen_binary64_reproduced": matches,
                             "row_close": values[index], "guard_holds_through_date": binary[index][1],
                             "why": "FROZEN_GUARDED_STATE_NEEDS_QUALITY_REVIEW"})
                continue
            if exact is None or not matches or not equivalent(value, exact):
                held.append({"shard": shard, "key": [row["security_id"], row["period_id"], "outReal"],
                             "why": "INDEPENDENT_REFERENCE_NOT_VERIFIED"})
                continue
            adjudicated.append({"shard": shard, "receipt_sha256": digest, "source_id": MCGD,
                                "security_id": row["security_id"], "period_id": row["period_id"],
                                "component_id": "outReal", "signal_available_at": row["signal_available_at"],
                                "project_version": row["project_version"], "raw": value,
                                "state": "FINITE", "previous_state": ERROR,
                                "previous_reason": row.get("reason"), "guard_holds_through_date": binary[index][1]})
            corrected_shards[shard] += 1
            count += 1
        proofs.append({"native": native, "keys_verified": count, "decimal_first_failed_session": days[failure].isoformat(),
                       "first_binary64_nonfinite_update_held": first_hold, "new_values": adjudicated})
    assert len(held) + corrected_shards.total() == progress["by_source"][MCGD].get(ERROR, 0)
    result = {"scope_sha256": scope_hash, "snapshot_id": manifest["snapshot_id"], "project_version": route["project_version"],
              "source_code": frozen, "covered_shards": len(progress["completed"]), "add_only": True,
              "values_verified": corrected_shards.total(), "frozen_binary64_reproduced": binary_matches,
              "original_rows_replaced": 0,
              "proofs": proofs, "still_held": held}
    path = ROOT / "handoff/日频递归MCGD有限值保护补证.json"
    atomic_json(path, result)
    assert json.loads(path.read_bytes()) == result
    return path, corrected_shards


if __name__ == "__main__":
    plan = json.loads(SCOPE.read_bytes())
    runtime = WorkspaceRuntime()
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    path, counts = adjudicate(progress, plan, runtime, pinned_routes(runtime, plan)[MCGD])
    print({"path": str(path), "keys_verified": counts.total(), "shards": counts})
