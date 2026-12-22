"""Fill only missing EMA/RSI/ATR archive keys using each security's first valid segment."""

from collections import Counter, defaultdict
import csv
import ctypes as C
from datetime import date
import fcntl
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

import price8_first_batch as batches
from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster, typed_quotes
from calculation527.catalog import registry
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import B28, MASK, STAGE, load_module


SOURCES = {"TALIB::EMA": (30, 30, ("close",)), "TALIB::RSI": (14, 15, ("close",)),
           "TALIB::ATR": (14, 15, ("close", "high", "low"))}
ANCHOR = "FIRST_CONTIGUOUS_VALID_SEGMENT_NO_RESTART"
VERSION = "FIRST_VALID_PRICE_SEGMENT_NO_RESTART_2021_2025_V1"
OUT = ROOT / "runs/price3-first-valid-segment-backfill-v1"
NATIVE = STAGE / "A_OHLCV与递归组件_v3"
PINS = {
    "native.py": "7fc7796b717bcb2bfb34655b139af0b62f4bf988d4c0a1acfe68476e674691d9",
    "source_reference.dylib": "dcfd617392d9524bd95cf7d5625217e79b1eacc49811c1a630d02dc3cdb551fd",
    "contract.json": "31565a7b47953dbcc2cae38df79a38f5e206f219b26e66e72baba5f336193f16",
}


def baseline(calendar, ready):
    batches.configure(False, fixed_full=True)
    old_summary = batches.OUTPUT / "summary.json"
    summary = json.loads(old_summary.read_text())
    jobs = batches.build_jobs()
    assert len(jobs) == summary["verified_shards"] == 241
    assert len(summary["jobs"]) == len(jobs)
    specs = {sid: entry for sid, entry in registry() if sid in SOURCES}
    assert set(specs) == set(SOURCES) and all(r["components"] == ["outReal"] for r in specs.values())
    rosters = {m: set(daily_price_roster(m.replace("-", ""))[0]) for m in summary["months"]}
    expected_days = {m: [d for d in calendar if d.isoformat()[:7] == m] for m in rosters}
    covered, missing, by_sid, old_pins = defaultdict(set), defaultdict(list), defaultdict(Counter), {}
    for job in jobs:
        month = job["month"]
        assert set(job["sources"]) == set(SOURCES)
        assert not covered[month].intersection(job["ids"])
        covered[month].update(job["ids"])
        path = batches.OUTPUT / job["name"]
        proof = batches.read_verified(job)
        old_pins[job["name"]] = proof["raw_sha256"]
        expected = {(n, d, sid) for n in job["ids"] for d in expected_days[month] for sid in SOURCES}
        status = Counter()
        with (path / "raw.csv").open(newline="") as stream:
            for row in csv.DictReader(stream):
                sid = row["source_id"]
                n = int(row["security_id"].split(":")[1])
                day = date.fromisoformat(row["session_date"])
                expected.remove((n, day, sid))
                assert row["component_id"] == "outReal" and row["project_version"] == specs[sid]["current_version"]
                assert row["signal_available_at"] == ready[day].isoformat()
                if row["status"] == "FINITE":
                    assert math.isfinite(float(row["raw"]))
                    status["finite"] += 1
                    by_sid[sid]["old_finite"] += 1
                else:
                    assert row["status"] == "SOURCE_NULL" and not row["raw"]
                    assert row["reason_codes"] == "KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET"
                    status["unavailable"] += 1
                    by_sid[sid]["old_null"] += 1
                    missing[n].append((day, sid, "OLD_SOURCE_NULL"))
        assert status.total() == proof["keys"]
        assert status["finite"] == proof["finite"] and status["unavailable"] == proof["unavailable"]
        for n, day, sid in sorted(expected):
            by_sid[sid]["old_absent"] += 1
            missing[n].append((day, sid, "OLD_ROW_ABSENT"))
    assert covered == rosters
    assert sum(c.total() for c in by_sid.values()) == 1506000
    return missing, by_sid, old_pins, hash_file(old_summary)


def first_segment(quotes, n, sessions, fields, calendar, ready):
    segment = []
    gap = None
    observed = {}
    for day in sessions:
        bar = quotes.get((n, day))
        if bar is not None:
            assert bar["source_row_id"] >= 0 and bar["bar_close_at"] == calendar[day][1]
            assert bar["available_at"] == ready[day] and type(bar["field_issue_mask"]) is int
        valid = bar is not None and all(
            bar[f] is not None and math.isfinite(bar[f]) and bar[f] > 0 and not bar["field_issue_mask"] & MASK[f]
            for f in fields
        )
        if valid and "high" in fields:
            assert bar["low"] <= bar["close"] <= bar["high"]
        if valid:
            observed[day] = (bar["source_row_id"], None)
            if gap is None:
                segment.append((day, bar))
        else:
            state = "NO_QUOTE_ON_TARGET_DAY" if bar is None else "INVALID_REQUIRED_PRICE_ON_TARGET_DAY"
            observed[day] = (None if bar is None else bar["source_row_id"], state)
            if segment and gap is None:
                gap = day
    return segment, gap, observed


def weighted(initial, weights, size, alpha):
    value = math.fsum(initial[:size]) / size
    yield value
    for x in weights:
        value = (1.0 - alpha) * value + alpha * x
        yield value


def calculate(sid, bars, period):
    close = [row["close"] for row in bars]
    if sid == "TALIB::EMA":
        return list(weighted(close, close[period:], period, 2.0 / (period + 1)))
    if sid == "TALIB::ATR":
        moves = [max(b["high"] - b["low"], abs(b["high"] - prior), abs(b["low"] - prior))
                 for b, prior in zip(bars[1:], close)]
        return list(weighted(moves, moves[period:], period, 1.0 / period))
    diffs = [later - earlier for earlier, later in zip(close, close[1:])]
    gains = [max(0.0, x) for x in diffs]
    losses = [max(0.0, -x) for x in diffs]
    gain = weighted(gains, gains[period:], period, 1.0 / period)
    loss = weighted(losses, losses[period:], period, 1.0 / period)
    return [100.0 * (a / (a + b)) if a + b > 0 else 50.0 for a, b in zip(gain, loss, strict=True)]


def pinned_checker():
    for name, digest in PINS.items():
        assert hash_file(NATIVE / name) == digest
    native = load_module("_backfill_ema_atr_c", NATIVE / "native.py")
    policy = json.loads((B28 / "bindings.json").read_text())
    rsi_pin = policy["named"]["RSI_reference"]
    rsi_path = Path(rsi_pin["path"])
    assert hash_file(rsi_path) == rsi_pin["sha256"]
    rsi = load_module("_backfill_rsi_c", rsi_path)
    rsi_native = rsi.PinnedRSIOracle(policy["RSI_policy"])
    for sid, (period, _, _) in SOURCES.items():
        parameters = policy["records"][sid]["accepted_route"]["parameters"]
        assert parameters.get("timeperiod", parameters.get("optInTimePeriod")) == period

    def verify(sid, rows, first, period):
        if sid == "TALIB::RSI":
            size = len(rows)
            data = (C.c_double * size)(*(b["close"] for b in rows))
            out, offset, count = (C.c_double * size)(), C.c_int(), C.c_int()
            code = rsi_native.lib.rsi(0, size - 1, data, period, C.byref(offset), C.byref(count), out)
            assert code == 0 and offset.value == first and count.value == size - first
            return out[:count.value]
        fields = SOURCES[sid][2]
        begin, result = native.call(sid, {f: [r[f] for r in rows] for f in fields}, {"optInTimePeriod": period})
        assert begin == first and len(result["outReal"]) == len(rows) - first
        return result["outReal"]

    return verify, {"ema_atr": PINS, "rsi_implementation": rsi_pin, "rsi_library": policy["RSI_policy"]["C_reference_library"]}


def write_delta(destination, targets, index, calendar, ready, manifest, checker):
    counts, months, errors = defaultdict(Counter), defaultdict(Counter), Counter()
    affected = defaultdict(list)
    for n in targets:
        affected[n % manifest["bucket_count"]].append(n)
    sessions = list(calendar)
    with gzip.open(destination, "wt", newline="", encoding="utf-8") as raw:
        columns = ["source_id", "security_id", "component_id", "session_date", "signal_available_at",
                   "raw", "status", "baseline_state", "project_version", "source_row_id",
                   "seed_date", "seed_source_row_id", "first_value_date", "first_break_date"]
        writer = csv.DictWriter(raw, fieldnames=columns)
        writer.writeheader()
        for ids in affected.values():
            lo = min(index[n] for n in ids)
            hi = max(d for n in ids for d, _, _ in targets[n])
            quotes = typed_quotes(ids, lo, hi, manifest, ("close", "high", "low"))
            for n in ids:
                latest = max(d for d, _, _ in targets[n])
                days = [d for d in sessions if index[n] <= d <= latest]
                per_source = defaultdict(list)
                for day, sid, old_state in targets[n]:
                    per_source[sid].append((day, old_state))
                for sid, wanted in per_source.items():
                    period, minimum, fields = SOURCES[sid]
                    segment, gap, observed = first_segment(quotes, n, days, fields, calendar, ready)
                    offset = {d: i for i, (d, _) in enumerate(segment)}
                    first_value = segment[minimum - 1][0] if len(segment) >= minimum else None
                    recoverable = any(offset.get(d, -1) >= minimum - 1 for d, _ in wanted)
                    primary = reference = ()
                    if recoverable:
                        bars = [row for _, row in segment]
                        primary = calculate(sid, bars, period)
                        reference = checker(sid, bars, minimum - 1, period)
                        assert len(primary) == len(reference) == len(segment) - minimum + 1
                    for day, old_state in sorted(wanted):
                        locator, issue = observed.get(day, (None, "NO_QUOTE_ON_TARGET_DAY"))
                        row_id = offset.get(day)
                        value = None
                        if issue:
                            state = issue
                        elif row_id is None:
                            assert gap is not None and gap < day
                            state = "AFTER_FIRST_SEGMENT_BREAK"
                        elif row_id < minimum - 1:
                            state = "INSUFFICIENT_WARMUP"
                        else:
                            value_index = row_id - minimum + 1
                            value, gold = primary[value_index], reference[value_index]
                            assert math.isfinite(value) and math.isfinite(gold)
                            assert math.isclose(value, gold, rel_tol=1e-12, abs_tol=1e-12), (n, sid, day, value, gold)
                            errors[sid] = max(errors[sid], abs(value - gold))
                            state = "FINITE"
                        counts[sid][state] += 1
                        months[day.isoformat()[:7]][state] += 1
                        writer.writerow(dict(source_id=sid, security_id=f"SHARADAR:{n}", component_id="outReal",
                                             session_date=day, signal_available_at=ready[day].isoformat(),
                                             raw=value, status=state, baseline_state=old_state,
                                             project_version=VERSION, source_row_id=locator,
                                             seed_date=segment[0][0] if segment else None,
                                             seed_source_row_id=segment[0][1]["source_row_id"] if segment else None,
                                             first_value_date=first_value, first_break_date=gap))
    return counts, months, errors


def run():
    with (OUT.parent / ".price3-first-segment.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if OUT.exists():
            report = json.loads((OUT / "receipt.json").read_text())
            assert hash_file(OUT / "overlay.csv.gz") == report["overlay_sha256"]
            return report
        manifest = pilot_inputs.store_manifest()
        store_manifest = pilot_inputs.daily_store() / "manifest.json"
        manifest_hash = hash_file(store_manifest)
        calendar = dict(sorted(pilot_inputs.calendar().items()))
        ready = pilot_inputs.delivery_index(list(calendar), calendar)
        targets, old, old_pins, summary_sha = baseline(calendar, ready)
        with Path(manifest["security_index"]).open(newline="") as stream:
            index = {int(r["permaticker"]): date.fromisoformat(r["source_min_date"])
                     for r in csv.DictReader(stream) if r["source_min_date"]}
        assert targets.keys() <= index.keys()
        checker, pins = pinned_checker()
        with TemporaryDirectory(dir=OUT.parent) as temp:
            stage = Path(temp) / "complete"
            stage.mkdir()
            raw = stage / "overlay.csv.gz"
            stats, months, errors = write_delta(raw, targets, index, calendar, ready, manifest, checker)
            for sid in old:
                assert stats[sid].total() == old[sid]["old_null"] + old[sid]["old_absent"]
            assert manifest_hash == hash_file(store_manifest)
            report = {"scope": "2021-2025_NASDAQ400_ONLY_PREVIOUSLY_EMPTY_OR_ABSENT", "version": VERSION,
                      "initialization": ANCHOR, "minimum_contiguous_bars": {sid: item[1] for sid, item in SOURCES.items()},
                      "baseline": old, "overlay": stats, "months": months, "maximum_absolute_error": errors,
                      "overlay_sha256": hash_file(raw), "baseline_summary_sha256": summary_sha,
                      "baseline_raw_pins": old_pins, "native_oracles": pins, "data_manifest_sha256": manifest_hash,
                      "snapshot_id": manifest["snapshot_id"], "baseline_overwritten": False,
                      "actual_historical_publication_verified": False}
            (stage / "receipt.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            stage.rename(OUT)
    return report


if __name__ == "__main__":
    result = run()
    print(json.dumps({k: result[k] for k in ("baseline", "overlay", "maximum_absolute_error", "minimum_contiguous_bars")},
                     ensure_ascii=False))
