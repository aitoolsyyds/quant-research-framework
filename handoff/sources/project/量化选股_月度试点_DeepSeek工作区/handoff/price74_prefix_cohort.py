"""Frozen fixed-seed technical series for the local 400-stock daily trial."""

import argparse
from collections import Counter
from datetime import date
from decimal import Decimal, DecimalException, localcontext
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from mcgd_frozen_reference import independent_after_decimal_failure
from price35_window_cohort import PINS, V3, V5, V6, equivalent, references
from price43_finite_cohort import FIELDS, prepare
from price6_corrections_cohort import verify_gate
from stc_exact_integer_prefix import certified_integer
from audit_first_fiscal_reuse import ROOT, hash_file
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import STAGE, WorkspaceRuntime, load_module


V7 = "A_多字段48技术组件_v7"
V7_PIN = "f88bd6584481901300427e8558720f5c5ffde1902cbbf015f76d8ffda4cbfe8c"
SCOPE = ROOT / "handoff/余下158项日频范围与种子.json"


def pinned_routes(runtime, plan):
    routes = {}
    for sid, spec in plan["sources"].items():
        if spec["group"] != "S03" or "kernel_kind" in spec:
            continue
        rec = runtime.rb["records"][sid]
        source = rec["accepted_route"]
        expected = spec["definition_version"]
        assert expected == source["project_version"] == rec["source_fixed_project_reference"]
        assert rec["effective_project_version"] == runtime.plan["records"][sid]["project_version"]
        assert rec["outputs"] == spec["components"] and rec["fields"] == spec["required_input_fields"]
        assert rec["minimum_prefix_bars"] == spec["minimum_prefix_bars"]
        assert rec["seed_policy"] == spec["seed_policy"] == "DECLARED_CONTEXT_SEED_NO_RESET"
        assert spec["registered_seed"] == ("1997-12-31" if sid == "TALIB::STC" else source["registered_seed_start"])
        routes[sid] = rec
    assert len(routes) == 74 and sum(len(rec["outputs"]) for rec in routes.values()) == 104
    return routes


def aligned(begin, rows, components, limit):
    if isinstance(rows, dict):
        assert set(rows) == set(components)
        rows = list(zip(*(rows[key] for key in components), strict=True))
    assert begin + len(rows) == limit
    assert all(len(values) == len(components) for values in rows)
    return begin, rows


def stable_v5_series(stable, name, close, params, indices):
    if name == "ht_phasor":
        series = stable.hilbert_decimal_parity(close)
        result = {i: series[i - 32] for i in indices}
    else:
        assert name in {"macd", "macdfix", "apo"}
        fixed = name == "macdfix"
        fast_n, slow_n = (12, 26) if fixed else sorted(
            [int(params["optInFastPeriod"]), int(params["optInSlowPeriod"])]
        )
        anchor = close[0]
        centered = [value - anchor for value in close]
        offset = 0 if name == "apo" else slow_n - fast_n
        slow = stable._smooth(centered, slow_n, .075 if fixed else None)
        fast = stable._smooth(centered[offset:], fast_n, .15 if fixed else None)
        start = slow_n - 1
        delta = [fast[i - offset - fast_n + 1] - base for i, base in enumerate(slow, start)]
        if name == "apo":
            result = {i: [delta[i - start]] for i in indices}
        else:
            signal_n = int(params.get("optInSignalPeriod", 1))
            signal = stable._smooth(delta, signal_n)
            result = {i: [delta[i - start], signal[i - start - signal_n + 1],
                          delta[i - start] - signal[i - start - signal_n + 1]] for i in indices}
    for i in {indices[0], indices[-1]}:
        assert result[i] == stable.endpoint(name, close[:i + 1], params)
    return result


def independent_v3_series(name, columns, params, indices):
    with localcontext() as ctx:
        ctx.prec = 80
        a = {field: list(map(Decimal, values)) for field, values in columns.items()}
        zero = Decimal(0)
        h, l, c, v = (a.get(f) for f in ("high", "low", "close", "volume"))
        n = int(params.get("optInTimePeriod", 1))
        size = len(next(iter(a.values())))
        state, total, result = zero, zero, {}
        wanted = set(indices)
        if name in {"rma", "natr"}:
            if name == "natr":
                changes = [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
                           for i in range(1, size)]
                start = n
            else:
                changes, start = c, n - 1
            state = sum(changes[:n], zero) / n
            beta = Decimal(n - 1) / n
            alpha = Decimal(1) - beta
            for i in range(start, size):
                if i > start:
                    state = alpha * changes[n + i - start - 1] + beta * state
                if i in wanted:
                    result[i] = [state / c[i] * 100 if name == "natr" and n != 1 else state]
            return result
        if name in {"nvi", "pvi"}:
            state = Decimal(1000)
        for i in range(size):
            if name == "ad":
                state += ((c[i] - l[i]) - (h[i] - c[i])) / (h[i] - l[i]) * v[i] if h[i] > l[i] else zero
            elif name == "vwap":
                state += (h[i] + l[i] + c[i]) / 3 * v[i]
                total += v[i]
            elif i > 0:
                if name == "obv":
                    state += v[i] if c[i] > c[i - 1] else -v[i] if c[i] < c[i - 1] else zero
                elif name in {"nvi", "pvi"} and (v[i] < v[i - 1] if name == "nvi" else v[i] > v[i - 1]):
                    state = state * c[i] / c[i - 1]
                elif name == "pvt":
                    state += (c[i] - c[i - 1]) / c[i - 1] * v[i]
                elif name == "wad":
                    state += c[i] - min(l[i], c[i - 1]) if c[i] > c[i - 1] else (
                        c[i] - max(h[i], c[i - 1]) if c[i] < c[i - 1] else zero
                    )
            if i in wanted:
                value = (state / total if total > 0 else zero) if name == "vwap" else state
                result[i] = [value + v[0] if name == "obv" else value]
        return result


def technical_series(runtime, rec, columns, indices):
    source = rec["accepted_route"]
    folder = STAGE / source["group"]
    name = source["source_entry"]["name"]
    runtime.r.checked(runtime.rb["groups"][source["group"]]["operator"])
    native = runtime.rr.module("native", folder / "native.py")
    sid = rec["source_id"]
    size = len(next(iter(columns.values())))
    if source["primary_lane"] == "project_raw":
        if source["group"] == V5:
            runtime.rr.module("stable_fosc", folder / "stable_fosc.py")
        stable = runtime.rr.module("stable_project", folder / "stable_project.py")
        if source["group"] == V5:
            return stable_v5_series(stable, name, columns["close"], source["parameters"], indices)
        begin, rows = stable.call_project(sid, columns)
    else:
        assert source["primary_lane"] == "native_raw"
        begin, rows = native.call(sid, columns["close"] if source["group"] in (V5, V6) else columns)
    assert begin == rec["minimum_prefix_bars"] - 1
    begin, rows = aligned(begin, rows, rec["outputs"], size)
    return {i: rows[i - begin] for i in indices}


def independent_series(oracles, rec, columns, indices):
    source = rec["accepted_route"]
    group = source["group"]
    entry = source["source_entry"]
    if group == V3:
        result = independent_v3_series(entry["name"], columns, source["parameters"], indices)
        for i in {indices[0], indices[-1]}:
            expected = oracles[group].answer(entry["name"], {f: v[:i + 1] for f, v in columns.items()},
                                             source["parameters"])
            assert result[i] == expected
        return result
    oracle = oracles[group]
    begin, rows = oracle.series(entry["name"], columns if group == V7 else columns["close"],
                                 source["parameters"], rec["minimum_prefix_bars"] - 1, entry["kind"])
    begin, rows = aligned(begin, rows, rec["outputs"], len(next(iter(columns.values()))))
    return {i: rows[i - begin] for i in indices}


def certified_series(runtime, oracles, rec, close, indices, cache):
    private = runtime.rr
    sid = rec["source_id"]
    key = sid.split("::")[1]
    start = rec["minimum_prefix_bars"] - 1
    if key == "STC":
        if "STC" not in cache:
            source = private.named("STC_kernel")
            private.module("interval_export", runtime.r.checked(runtime.rb["named"]["STC_interval"]))
            parameters = rec["accepted_route"]["parameters"]
            proof = json.loads((ROOT / "handoff/日频STC同分母精确计算复核.json").read_bytes())
            exact_source = Path(__file__).with_name("stc_exact_integer_prefix.py")
            assert proof["new_exact_kernel_sha256"] == hash_file(exact_source)
            assert proof["frozen_kernel_sha256"] == hash_file(Path(source.__file__))
            assert parameters == {"fast": 23, "slow": 50, "cycle": 10}
            assert proof["short_full_certificate_cases"] == 4
            assert sum(r["exact_rows_and_export_certificates"] for r in proof["full_prefix_comparisons"]) == 2510
            cache["STC"] = certified_integer(close, **parameters, bits=256, bound_type=source.Bound)
        cert = cache["STC"]
        assert cert["lookback"] == start
        export = private.named("STC_export")
        outputs = {}
        for i in indices:
            ordinal = i - start
            if ordinal >= len(cert["outputs"]):
                outputs[i] = [(None, None, cert.get("state"))]
                continue
            value, state, evidence = export.endpoint({
                "state": "CERTIFIED", "outputs": cert["outputs"][ordinal:ordinal + 1],
                "first_branches": cert["first_branches"][ordinal:ordinal + 1],
                "certificates": cert["certificates"][ordinal:ordinal + 1],
            })
            outputs[i] = [(value, None, evidence if state == "CERTIFIED_RATIONAL_TARGET" else state)]
        return outputs
    kind = "MAMA" if key == "MAMA" else "HT"
    if kind not in cache:
        cache[kind] = private.ht(close, kind, "current_security")
        private.ht_cache.clear()
    cert = cache[kind]
    assert cert["lookback"] == start
    entries = {row["ordinal"]: row[key] for row in cert["outputs"] if key in row}
    begin, desired = oracles[V6].series(key.lower(), close, rec["accepted_route"]["parameters"],
                                       start, "STRICT_PREFIX_STATE")
    begin, desired = aligned(begin, desired, rec["outputs"], len(close))
    return {i: [(item["raw"], ref, item["status"]) for item, ref in
                zip(entries[i], desired[i - begin], strict=True)] for i in indices}


def series_results(runtime, oracles, rec, columns, indices, cache):
    if rec["kind"] != "TECHNICAL_PREFIX":
        return certified_series(runtime, oracles, rec, columns["close"], indices, cache)
    native = technical_series(runtime, rec, columns, indices)
    failure = None
    try:
        reference = independent_series(oracles, rec, columns, indices)
    except DecimalException:
        if rec["source_id"] != "TALIB::MCGD":
            raise
        length = rec["accepted_route"]["parameters"]["optInTimePeriod"]
        reference, failure, _ = independent_after_decimal_failure(columns["close"], length, indices)
    return {i: [(value, desired, "MCGD_GUARDED_STATE_NEEDS_QUALITY_REVIEW" if failure is not None
                 and i >= failure else None) for value, desired in zip(native[i], reference[i], strict=True)]
            for i in indices}


def state_value(value, desired, certificate, kind):
    valid = type(value) is (int if kind == "integer" else float) and math.isfinite(value)
    if isinstance(certificate, dict) and certificate.get("certificate_status") == "CERTIFIED_RATIONAL_TARGET":
        return ("FINITE", value) if valid else ("HELD_UNCERTIFIED_RECURSION", None)
    if certificate is not None and certificate not in ("CERTIFIED", "CERTIFIED_INTEGER"):
        return "HELD_UNCERTIFIED_RECURSION", None
    if valid and desired is not None:
        desired = Decimal(desired)
        if (value == desired if kind == "integer" else equivalent(value, desired)):
            return "FINITE", value
    return "HELD_INDEPENDENT_DISAGREEMENT", None


def frozen_column(quotes, native, days, field):
    return [prepare(quotes.get((native, day)), field) for day in days]


def security_rows(rt, oracles, routes, specs, quotes, native, days, day_index, targets, ready):
    columns = {f: frozen_column(quotes, native, days, f) for f in FIELDS}
    cache = {}
    for sid, rec in routes.items():
        spec = specs[sid]
        seed = date.fromisoformat(spec["registered_seed"])
        absolute_seed = day_index[seed]
        required = rec["fields"]
        missing = next(((i, f) for i in range(absolute_seed, len(days)) for f in required
                        if columns[f][i] is None), None)
        valid_end = missing[0] if missing else len(days)
        warmup = rec["minimum_prefix_bars"] - 1
        indices = [day_index[d] - absolute_seed for d in targets
                   if absolute_seed + warmup <= day_index[d] < valid_end]
        verified, failure = {}, None
        if indices:
            interval = {f: columns[f][absolute_seed:valid_end] for f in required}
            try:
                verified = series_results(rt, oracles, rec, interval, indices, cache)
                assert set(verified) == set(indices)
            except (ArithmeticError, AssertionError, IndexError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                failure = f"{type(exc).__name__}: {exc}"
        for day in targets:
            i = day_index[day] - absolute_seed
            for j, component in enumerate(rec["outputs"]):
                evidence = {}
                if missing and day_index[day] >= missing[0]:
                    state = "HELD_MISSING_REGISTERED_SEED" if missing[0] == absolute_seed else "SOURCE_NULL"
                    value = None
                    evidence = {"first_invalid_session": days[missing[0]].isoformat(), "required_field": missing[1],
                                "reason": "REQUIRED_PREFIX_GAP_NO_RESET"}
                elif i < warmup:
                    state, value = "SOURCE_NULL", None
                    evidence = {"reason": "INSUFFICIENT_DECLARED_SEED_WARMUP"}
                elif failure is not None:
                    state, value = "HELD_REFERENCE_OR_KERNEL_ERROR", None
                    evidence = {"reason": failure}
                else:
                    observed, desired, certificate = verified[i][j]
                    state, value = state_value(observed, desired, certificate, rec["declared_types"][component])
                    if state != "FINITE":
                        evidence = {"observed": repr(observed), "independent": str(desired), "certificate": certificate}
                    elif certificate is not None:
                        evidence = {"certificate": certificate}
                yield dict(source_id=sid, component_id=component, security_id=f"SHARADAR:{native}",
                           period_id=day.isoformat(), signal_available_at=ready[day].isoformat(),
                           project_version=spec["definition_version"], source_route_id=rec["accepted_route"].get("route_id"),
                           seed_date=seed.isoformat(), state=state, raw=value, **evidence)


def rosters(plan, calendar, ready):
    membership = {}
    monthly_hashes = {}
    for month, spec in sorted(plan["months"].items()):
        ids, roster_pin, roster_period, roster_clock = daily_price_roster(month)
        assert roster_pin == spec["roster_sha256"] and roster_period == spec["roster_period"]
        days = [day for day in calendar if day.strftime("%Y%m") == month]
        assert len(days) == spec["sessions"] and roster_clock <= ready[days[0]]
        assert days[0].isoformat() == spec["first_session"] and days[-1].isoformat() == spec["last_session"]
        monthly_hashes[month] = roster_pin
        for native in ids:
            membership.setdefault(native, []).extend(days)
        if month == "202501":
            sample = ids[0]
            membership[sample] = [day for day in membership[sample] if day.strftime("%Y%m") != month]
    assert sum(map(len, membership.values())) + plan["months"]["202501"]["sessions"] == 502000
    return membership, monthly_hashes


def run_timeline(native):
    candle_gate = verify_gate()
    plan = json.loads(SCOPE.read_bytes())
    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    membership, monthly_hashes = rosters(plan, grid, ready)
    targets = membership[native]
    out = ROOT / "runs" / f"price74-timeline-{native}"
    if out.exists():
        rec = json.loads((out / "receipt.json").read_bytes())
        assert rec["raw_sha256"] == hash_file(out / "raw.jsonl.gz") and rec["scope_sha256"] == hash_file(SCOPE)
        return rec
    if not targets:
        raise ValueError("Stock has no uncomputed targets")
    runtime = WorkspaceRuntime()
    routes = pinned_routes(runtime, plan)
    seeds = {date.fromisoformat(plan["sources"][sid]["registered_seed"]) for sid in routes}
    days = grid[grid.index(min(seeds)):grid.index(targets[-1]) + 1]
    day_index = {day: i for i, day in enumerate(days)}
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = typed_quotes([native], days[0], days[-1], manifest, FIELDS)
    for _ in archive_grid([native], days, {day: cal[day][1] for day in days}, ready, quotes, manifest["snapshot_id"]):
        pass
    oracles, _ = references()
    oracle_path = STAGE / V7 / "oracle.py"
    assert hash_file(oracle_path) == V7_PIN
    oracles[V7] = load_module("_price74_math_v7", oracle_path)
    by_source = {sid: Counter() for sid in routes}
    states = Counter()
    with TemporaryDirectory(dir=out.parent, prefix=".price74-timeline-") as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for row in security_rows(runtime, oracles, routes, plan["sources"], quotes, native, days,
                                     day_index, targets, ready):
                states[row["state"]] += 1
                by_source[row["source_id"]][row["state"]] += 1
                stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        assert states.total() == len(targets) * 104
        receipt = {"native": native, "keys": states.total(), "states": states, "by_source": by_source,
                   "target_sessions": [day.isoformat() for day in targets],
                   "roster_sha256": {m: monthly_hashes[m] for m in sorted({d.strftime("%Y%m") for d in targets})},
                   "scope_sha256": hash_file(SCOPE), "candle_closeout_sha256": candle_gate,
                   "raw_sha256": hash_file(raw), "independent_pins": {**PINS, V7: ("oracle.py", V7_PIN)},
                   "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(out)
    return receipt


def run(period, offset, count):
    candle_gate = verify_gate()
    plan = json.loads(SCOPE.read_bytes())
    rt = WorkspaceRuntime()
    routes = pinned_routes(rt, plan)
    roster, roster_pin, roster_period, roster_clock = daily_price_roster(period)
    window = plan["months"][period]
    ids = roster[offset:offset + count]
    assert len(ids) == count and 0 <= offset < 400 and count > 0
    assert roster_pin == window["roster_sha256"] and roster_period == window["roster_period"]
    out = ROOT / "runs" / f"price74-prefix-{period}-offset{offset}-n{count}"
    if out.exists():
        rec = json.loads((out / "receipt.json").read_bytes())
        assert rec["raw_sha256"] == hash_file(out / "raw.jsonl.gz") and rec["scope_sha256"] == hash_file(SCOPE)
        return rec

    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    start, end = (grid.index(date.fromisoformat(window[field])) for field in ("first_session", "last_session"))
    targets = grid[start:end + 1]
    assert len(targets) == window["sessions"] and roster_clock <= ready[targets[0]]
    seeds = {date.fromisoformat(plan["sources"][sid]["registered_seed"]) for sid in routes}
    days = grid[grid.index(min(seeds)):end + 1]
    day_index = {day: i for i, day in enumerate(days)}
    assert seeds <= day_index.keys()
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = typed_quotes(ids, days[0], days[-1], manifest, FIELDS)
    closes = {day: cal[day][1] for day in days}
    oracles, _ = references()
    oracle_path = STAGE / V7 / "oracle.py"
    assert hash_file(oracle_path) == V7_PIN
    oracles[V7] = load_module("_price74_math_v7", oracle_path)
    by_source = {sid: Counter() for sid in routes}
    states = Counter()
    with TemporaryDirectory(dir=out.parent, prefix=".price74-prefix-") as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for native in ids:
                # Read each typed quote through the existing snapshot/clock guard.
                for _ in archive_grid([native], days, closes, ready, quotes, manifest["snapshot_id"]):
                    pass
                for row in security_rows(rt, oracles, routes, plan["sources"], quotes, native, days,
                                         day_index, targets, ready):
                    states[row["state"]] += 1
                    by_source[row["source_id"]][row["state"]] += 1
                    stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        assert states.total() == count * len(targets) * 104
        receipt = {"period": period, "offset": offset, "securities": count, "keys": states.total(),
                   "states": states, "by_source": by_source, "roster_sha256": roster_pin,
                   "scope_sha256": hash_file(SCOPE), "candle_closeout_sha256": candle_gate,
                   "raw_sha256": hash_file(raw), "independent_pins": {**PINS, V7: ("oracle.py", V7_PIN)},
                   "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period", nargs="?")
    parser.add_argument("--native", type=int)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=1)
    args = parser.parse_args()
    if (args.native is None) == (args.period is None):
        parser.error("Supply a month or --native")
    result = run_timeline(args.native) if args.native is not None else run(args.period, args.offset, args.count)
    print({key: value for key, value in result.items() if key not in {"by_source", "target_sessions", "roster_sha256"}}, flush=True)
