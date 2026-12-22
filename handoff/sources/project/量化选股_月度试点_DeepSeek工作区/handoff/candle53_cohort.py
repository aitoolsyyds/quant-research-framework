"""Frozen daily candle calculations on the workspace's typed price archive."""

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from audit_first_fiscal_reuse import ROOT, hash_file
from cross_reference_audit import month_roster
from quant_pilot import pilot_inputs
from quant_pilot import price265_workspace as price


SOURCE = price.STAGE / "A_蜡烛53与技术排程_v4"
ORACLE_PINS = {
    "predicate_oracle.py": "5fec9c18de62bd7be1390f72c20e77bad81b533e739418290a371b33f407743e",
    "contract.json": "3ab27d60b500e8022dd46eb44d03c50851661fabf0477adc530e02526e63f48a",
    "predicate_programs.json": "086a93f12bc8bedc5ff9241971f925a767b1c669a515772b8a815a762179ff83",
}
DEPENDENCY_PIN = "36f5e5081dbbdf54a772733626c038b1c17c574bed342a2a04bdf37d740cdff6"
LEGACY = price.STAGE / "A_OHLCV与递归组件_v3"
LEGACY_PINS = {
    "math_oracle.py": "3b6db698616470e5b54530538cbfc2f6b611ec90d1f6edfc6e4489a6dbe48fd7",
    "dependencies.py": "b5a1e1378ac2488ed985925c65f0b4b3cdb9966a6ee0297d9ad370891bbb1ea7",
}
OHLC = ("open", "high", "low", "close")


def typed_quotes(ids, first, last, manifest, fields=OHLC):
    store = pilot_inputs.daily_store()
    buckets = defaultdict(list)
    for native in ids:
        buckets[native % manifest["bucket_count"]].append(native)
    quotes = {}
    for bucket, members in sorted(buckets.items()):
        table = pq.read_table(
            store / f"bucket_{bucket:02d}.parquet",
            columns=["permaticker", "date", "source_row_id", "field_issue_mask", "bar_close_at", "available_at", *fields],
            filters=[("permaticker", "in", members), ("date", ">=", first), ("date", "<=", last)],
            use_threads=False,
        )
        for row in table.to_pylist():
            key = row["permaticker"], row["date"]
            if key in quotes:
                raise ValueError(f"duplicate typed quote {key}")
            quotes[key] = row
    return quotes


def archive_grid(ids, days, close_by_day, ready_by_day, quotes, snapshot):
    for day in days:
        for native in ids:
            quote = quotes.get((native, day))
            expected_close, expected_ready = close_by_day[day], ready_by_day[day]
            if quote is not None and (
                not isinstance(quote["field_issue_mask"], int)
                or quote["source_row_id"] is None
                or quote["bar_close_at"] != expected_close
                or quote["available_at"] != expected_ready
            ):
                raise ValueError(f"unreconciled typed quote {native} {day}")
            row = {
                "origin": price.ORIGIN, "security_id": f"SHARADAR:{native}",
                "session_date": datetime.combine(day, time()),
                "calendar_bar_close_at": expected_close, "calendar_assumed_available_at": expected_ready,
                "source_snapshot_id": snapshot,
                "source_observation_present": quote is not None,
                "native_key_state": "EXACT_SNAPSHOT_JOIN" if quote is not None else None,
                "field_issue_mask": quote["field_issue_mask"] if quote is not None else 0,
                "assumed_available_at": expected_ready, "measured_available": None,
                "published_at": None, "available_at": None,
            }
            for field in price.FIELDS:
                value = quote.get(field) if quote is not None else None
                row[field] = value
                row[field + "_purpose_quality_ready"] = value is not None and math.isfinite(value) and value > 0
            yield row


def independent(oracle, sid, fields, rows):
    columns = {field: [] for field in OHLC}
    required_missing = False
    for quote in rows:
        for field in OHLC:
            if field not in fields:
                # The oracle interface requires four finite arrays. Its pinned
                # dependency contract lists which arrays the rule actually reads.
                columns[field].append(float("nan"))
                continue
            value = quote[field] if quote is not None else None
            if (value is None or not math.isfinite(value) or value <= 0
                    or quote["field_issue_mask"] & price.MASK[field]):
                required_missing = True
            columns[field].append(value)
    if required_missing:
        return "SOURCE_NULL", None
    for field in set(OHLC) - set(fields):
        columns[field] = [0.0] * len(rows)
    return "FINITE", oracle.answer(sid, columns)


def legacy_independent(oracle, entry, positions, rows):
    columns = {field: [0.0] * len(rows) for field in OHLC}
    for field, indices in positions.items():
        for idx in indices:
            quote = rows[idx]
            value = quote[field] if quote is not None else None
            if value is None or not math.isfinite(value) or value <= 0 or quote["field_issue_mask"] & price.MASK[field]:
                return "SOURCE_NULL", None
            columns[field][idx] = value
    answer, = oracle.answer(entry["name"], columns, entry["parameters"])
    assert answer == int(answer)
    return "FINITE", int(answer)


def daily_price_roster(period):
    first = date.fromisoformat(f"{period[:4]}-{period[4:]}-01")
    prior = (first - timedelta(days=1)).strftime("%Y%m")
    if prior == "202012":
        source = ROOT / "handoff" / "price8-initial-202012-pool.json"
        receipt = json.loads(source.read_text())
        assert receipt["pool_reference_month"] == prior
        ids = sorted(int(s.split(":")[1]) for s in receipt["security_ids"])
        digest = hash_file(source)
    else:
        ids, digest = month_roster(prior)
        source = ROOT / "runs" / f"pilot6-{prior}-delayed-v1" / "receipt.json"
        receipt = json.loads(source.read_text())
    assert len(set(ids)) == len(ids) == 400
    return ids, digest, prior, datetime.fromisoformat(receipt["cutoff"])


def run(period, offset, count, only_day, legacy=False):
    day_month = period[:4] + "-" + period[4:]
    batch = "candle8" if legacy else "candle53"
    out = ROOT / "runs" / f"{batch}-{period}-offset{offset}-n{count}-{only_day or 'month'}"
    initial_ids, roster_hash, roster_period, roster_at = daily_price_roster(period)
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert receipt["raw_sha256"] == hash_file(out / "raw.jsonl.gz")
        assert receipt["roster_sha256"] == roster_hash and receipt["roster_period"] == roster_period
        return receipt

    oracle_dir, pins = (LEGACY, LEGACY_PINS) if legacy else (SOURCE, ORACLE_PINS)
    for filename, digest in pins.items():
        assert hash_file(oracle_dir / filename) == digest
    assert hash_file(price.C41 / "actual_OHLC_dependencies.json") == DEPENDENCY_PIN
    oracle_file = "math_oracle.py" if legacy else "predicate_oracle.py"
    oracle = price.load_module(f"_workspace_{batch}_oracle", oracle_dir / oracle_file)
    runtime = price.WorkspaceRuntime()
    lane = "v3" if legacy else "v4"
    routes = {
        sid: route for sid, route in runtime.c.frozen.ROUTES.items()
        if runtime.c.SPEC["groups"][route["group"]]["technical_kind"] == lane
    }
    legacy_dependencies = None
    if legacy:
        assert len(routes) == 8
        legacy_dependencies = price.load_module("_workspace_candle8_dependencies", LEGACY / "dependencies.py")
    else:
        assert len(routes) == 53 and set(routes) == set(oracle.CFG["functions"])
    ids = initial_ids[offset:offset + count]
    assert len(ids) == count and ids
    calendar = pilot_inputs.calendar()
    close_by_day = {day: clocks[1] for day, clocks in calendar.items()}
    all_days = sorted(calendar)
    ready_by_day = {day: close_by_day[following] for day, following in zip(all_days, all_days[1:])}
    targets = [day for day in all_days if day.isoformat().startswith(day_month)]
    if only_day is not None:
        day = date.fromisoformat(only_day)
        assert day in targets
        targets = [day]
    assert roster_at <= ready_by_day[targets[0]]
    window = max(route["source_entry"]["container_bars"] for route in routes.values())
    days = all_days[all_days.index(targets[0]) - window + 1:all_days.index(targets[-1]) + 1]
    assert days[window - 1] == targets[0]
    manifest = pilot_inputs.store_manifest()
    quotes = typed_quotes(ids, days[0], days[-1], manifest)
    source_digest = hashlib.sha256()
    for key, quote in sorted(quotes.items()):
        source_digest.update(json.dumps([key, quote], default=str, sort_keys=True).encode("utf-8") + b"\n")
    ctx = runtime.context(list(archive_grid(ids, days, close_by_day, ready_by_day, quotes, manifest["snapshot_id"])))
    symbols = [f"SHARADAR:{native}" for native in ids]
    ctx.x["schedules"] = [
        {"period_id": day.isoformat(), "index": days.index(day), "signal_at": ready_by_day[day].isoformat(),
         "output_ids": symbols}
        for day in targets
    ]
    states, blocked, nonzero = Counter(), Counter(), Counter()
    with TemporaryDirectory(dir=out.parent) as temporary:
        stage = Path(temporary) / "committed"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8") as stream:
            for sid, route in sorted(routes.items()):
                entry = route["source_entry"]
                width = entry["container_bars"]
                if legacy:
                    positions = legacy_dependencies.positions(entry, width)
                else:
                    fields = runtime.c.DEPS[sid]["actual_fields"]
                    assert width == oracle.CFG["functions"][sid]["container_bars"]
                assert len(route["outputs"]) == 1
                expected_keys = {(day.isoformat(), native) for native in ids for day in targets}
                for row in runtime.execute(sid, ctx):
                    key = row["period_id"], row["native_security_id"]
                    expected_keys.remove(key)
                    assert row["component_id"] == route["outputs"][0]
                    end = row["emitted_index"]
                    assert days[end].isoformat() == key[0]
                    source = [quotes.get((key[1], day)) for day in days[end - width + 1:end + 1]]
                    if legacy:
                        expect_status, expect_raw = legacy_independent(oracle, entry, positions, source)
                    else:
                        expect_status, expect_raw = independent(oracle, sid, fields, source)
                    agreed = (row["status"], row["raw"]) == (expect_status, expect_raw)
                    status = row["status"] if agreed else "HELD_INDEPENDENT_DISAGREEMENT"
                    states[status] += 1
                    if agreed and expect_raw not in (None, 0):
                        nonzero[sid] += 1
                    if not agreed:
                        blocked[sid] += 1
                    record = {k: row[k] for k in (
                        "source_id", "component_id", "project_version", "security_id", "period_id",
                        "signal_available_at", "latest_input_available_at", "reason_codes",
                    )}
                    record.update(status=status, raw=row["raw"] if agreed else None)
                    if not agreed:
                        record.update(native_result=[row["status"], row["raw"]], independent_result=[expect_status, expect_raw])
                    stream.write(json.dumps(record, ensure_ascii=False) + "\n")
                assert not expected_keys
        expected = len(routes) * len(ids) * len(targets)
        assert sum(states.values()) == expected
        receipt = {
            "period": period, "roster_sha256": roster_hash, "roster_period": roster_period,
            "roster_available_at": roster_at.isoformat(), "roster_basis": "PREVIOUS_MONTH_KNOWN_TARGET_POOL",
            "source_ids": sorted(routes),
            "snapshot_id": manifest["snapshot_id"], "typed_reader": "COMPLETE_PERMATICKER_DATE_WITH_FIELD_ISSUE_MASK",
            "input_start": days[0].isoformat(), "input_end": days[-1].isoformat(),
            "typed_input_sha256": source_digest.hexdigest(),
            "typed_source_rows": len(quotes), "typed_source_missing": len(ids) * len(days) - len(quotes),
            "target_days": len(targets), "target_securities": len(ids), "expected_keys": expected,
            "matching_keys": expected - sum(blocked.values()), "result_states": dict(states),
            "unresolved_by_source": dict(blocked), "nonzero_by_source": dict(nonzero),
            "availability": "HISTORICAL_NEXT_SESSION_CLOSE_MODEL_ONLY", "actual_publication_proven": False,
            "oracle_pins": pins, "dependencies_sha256": DEPENDENCY_PIN, "raw_sha256": hash_file(raw),
        }
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        os.rename(stage, out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=8)
    parser.add_argument("--day")
    parser.add_argument("--legacy", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run(args.period, args.offset, args.count, args.day, args.legacy), ensure_ascii=False))
