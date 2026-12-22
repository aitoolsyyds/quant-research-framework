"""Workspace-only completed-month evaluator for five FF3/RF reference factors."""

import argparse
from collections import Counter
import csv
from datetime import date, datetime
from decimal import Decimal, localcontext
from fractions import Fraction
from itertools import pairwise
import json
import math
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pandas as pd

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.catalog import CORRECTIONS, NATIVE, registry
from fiscal_independent_202503 import checked
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import load_module


FIELDS = {"price_index": ("closeadj", 800), "price_split": ("close", 776), "volume": ("volume", 784)}
UPSTREAM = NATIVE.parent / "C_REAL参考日期RF五项接入_v46"


def load_references():
    manifest = UPSTREAM / "delivery_manifest.json"
    assert hash_file(manifest) == "6b9263e2407accc2ae56cb465486501ff4d8d04882302d20ffb8b285ddbde605"
    pins = {Path(p["path"]).name: p for p in json.loads(manifest.read_text())["files"]}
    bridge = load_module("_workspace_reference5_bridge", checked(pins["bridge.py"]))
    runtime = bridge.Runtime()
    plan = json.loads(checked(pins["readset_plan.json"]).read_text())
    dates, calendar_pin, monthly = plan["payload"][:3]
    _, rf, sessions = runtime.parse(*(checked(p).read_bytes() for p in (dates, monthly, calendar_pin)))
    runtime.time.load_sessions = lambda path=None: (sessions, None)
    mask = runtime.wrapper.FF3DateValidity()
    mask.time.load_sessions = runtime.time.load_sessions
    assert mask.source["sha256"] == dates["sha256"]
    return bridge, runtime, rf, sessions, (dates, calendar_pin, monthly), mask


def contract_context(bridge, runtime, mask, monthly, score, sessions, symbols, quote_rows):
    # Preserve the frozen REAL context's role and time methods while binding the
    # research workspace's own calendar, native roster and typed store.
    context = object.__new__(bridge.RealContext)
    context.rt = runtime
    context.time = runtime.time
    context.dates = [d.isoformat() for d, _, _ in sessions]
    context.index = {d: i for i, d in enumerate(context.dates)}
    context.sessions = [{"date": d.isoformat(), "close_at": close.isoformat(), "input_ready_at": ready.isoformat()}
                        for d, close, ready in sessions]
    mask_view = mask.lookup(context.dates, score["score_at"], purpose=runtime.wrapper.PURPOSE,
                            route_id=runtime.wrapper.ROUTE, source_family="FF3")
    gate = runtime.time.evaluate_time(context.dates, score["score_at"], purpose=runtime.time.PURPOSE)
    month_clock = {item["original_RF_month"]: item["research_use_not_before"] for item in gate["periods"]}
    assert mask_view["modeled_research_use_not_before"] == gate["research_use_not_before"]
    assert set(context.dates) == {row["observation_date"] for row in mask_view["rows"]}
    context.ff = {row["observation_date"]: {
        "state": "KNOWN", "market_nonmissing": row["market_nonmissing"],
        "assumed_available_at": month_clock[row["observation_date"][:7].replace("-", "")],
        "locator": f'REAL_FF3_BOOL:{row["source_member"]}:{row["source_line"]}',
    } for row in mask_view["rows"]}
    context.rf = {}
    for month, assumed in month_clock.items():
        row = monthly["rows"][month]
        valid = row["values"]["RF"] is not None
        context.rf[month] = {"state": "VALID" if valid else "SOURCE_NULL",
                             "value": float(row["raw"]["RF"]) if valid else None,
                             "assumed_available_at": assumed,
                             "locator": f'REAL_FF_MONTH_PERCENT:{monthly["member"]}:{row["source_line"]}'}
    snapshot = pilot_inputs.store_manifest()["snapshot_id"]
    context.dto = {"origin": "REAL", "snapshot_id": snapshot, "ids": symbols}
    context.scores = [score]
    context.rows = {}
    for d, close, ready in sessions:
        day = d.isoformat()
        for pid in symbols:
            row = quote_rows.get((pid, d))
            cells = {}
            for role, (field, mask_bits) in FIELDS.items():
                unit_field, unit = runtime.c.UNITS[role]
                if row is None:
                    state, value = "SOURCE_NULL", None
                else:
                    assert row.bar_close_at == close and row.available_at == ready and row.snapshot_id == snapshot
                    assert row.available_by_signal
                    raw = getattr(row, field)
                    value = float(raw) if raw is not None else math.nan
                    state = "VALID" if math.isfinite(value) and not row.field_issue_mask & mask_bits else "KNOWN_INVALID"
                cells[role] = {"state": state, "value": value, "source_field": unit_field, "unit": unit,
                               "snapshot_id": snapshot, "assumed_available_at": ready.isoformat(),
                               "locator": f"REAL_OHLCV:{pid.split(':')[1]}:{day}:{field}"}
            context.rows[pid, day] = {"fields": cells}
    return context


def variance(values):
    if len(values) < 2:
        return None
    mean = sum(values, Fraction()) / len(values)
    return sum(((v - mean) ** 2 for v in values), Fraction()) / (len(values) - 1)


def nonconstant(values):
    v = variance(values)
    return v is not None and v > Fraction("0.000001") ** 2 and sum(x == 0 for x in values) * 10 < len(values) * 9


def bind_current_price_high(runtime):
    path = CORRECTIONS / "jkp_price_to_high_v2.py"
    digest = hash_file(path)
    assert digest == "4abb3e6aa1fb8bc775b0e7af9f26041ce1a95e388c9749c6ff4dcba26aab0c9d"
    correction = load_module("_workspace_current_price_high_definition", path)
    prior = runtime.c.price_to_high

    def last_selected(base):
        # The registered correction uses the last qualifying date even when
        # the split-adjusted price is missing. The frozen kernel owns the rest.
        last = max(base, key=lambda row: row["original_date"], default=None)
        return prior(base) if last is not None and last["price"] is not None else None

    runtime.c.price_to_high = last_selected
    return correction.SOURCE, correction.VERSION, digest


def independent_value(kind, period, begin, pid, sessions, quote_rows, daily, rf):
    def valid(d, field, reject, at):
        row = quote_rows.get((pid, d))
        if row is None:
            return None
        assert row.available_at == at
        raw = getattr(row, field)
        if (raw is None or row.field_issue_mask & reject or not math.isfinite(float(raw))
                or (raw < 0 if field == "volume" else raw <= 0)):
            return None
        return Fraction(float(raw))

    selected = []
    exclusions = Counter()
    for prev, cur in pairwise(sessions):
        day, _, ready = cur
        month = day.strftime("%Y%m")
        if month < begin:
            continue
        if not daily[day.strftime("%Y%m%d")]["market_valid"]:
            exclusions["FF3_DATE_MASK_FALSE_NOT_ZERO_RETURN"] += 1
            continue
        assert prev[0].strftime("%Y%m%d") in daily
        lag = valid(prev[0], "closeadj", 800, prev[2])
        now = valid(day, "closeadj", 800, ready)
        rate = rf[month]["rf"]
        if lag is None or now is None or rate is None:
            exclusions["KNOWN_MISSING_OR_HELD_RETURN_RF"] += 1
            continue
        if (day - prev[0]).days > 14:
            exclusions["CALENDAR_GAP_GT14_NO_COMPRESSED_RETURN"] += 1
            continue
        ret = now / lag - 1
        px = valid(day, "close", 776, ready) if kind in ("prc_highprc_252d", "ami_126d") else None
        volume = valid(day, "volume", 784, ready) if kind == "ami_126d" else None
        dolvol = px * volume if px is not None and volume is not None else None
        selected.append((month, ret, ret - rate / 2100, px, dolvol))
    zeros = Counter(month for month, ret, _, _, _ in selected if ret == 0)
    kept = [r for r in selected if zeros[r[0]] < 10]
    if len(kept) != len(selected):
        exclusions["PROJECT_MONTHLY_ZERO_OBS_GE10"] = len(selected) - len(kept)
    all_rets = [r[1] for r in kept]
    latest = [r[1] for r in kept if r[0] == period]
    expected = None
    if kind == "prc_highprc_252d":
        prices = [r[3] for r in kept if r[3] is not None]
        if len(prices) >= 120 and kept[-1][3] is not None and nonconstant(prices):
            expected = kept[-1][3] / max(prices)
    elif kind == "ami_126d":
        paired = [(r[1], r[4]) for r in kept if r[4] is not None]
        positive = [(ret, dv) for ret, dv in paired if dv]
        if len(paired) >= 60 and positive and nonconstant(all_rets):
            expected = sum((abs(val) * 10**6 / dv for val, dv in positive), Fraction()) / len(positive)
    elif len(latest) >= 15 and nonconstant(latest):
        top = sum(sorted(latest)[-5:], Fraction()) / 5
        if kind == "rmax1_21d":
            expected = max(latest)
        elif kind == "rmax5_21d":
            expected = top
        elif len(kept) >= 120 and nonconstant(all_rets):
            v = variance([r[2] for r in kept])
            if v:
                with localcontext() as ctx:
                    ctx.prec = 80
                    expected = (Decimal(top.numerator) / Decimal(top.denominator)
                                / (Decimal(v.numerator) / Decimal(v.denominator)).sqrt())
    return (None if expected is None else float(expected)), len(kept), exclusions


def read_reference_independently(pins):
    from io import BytesIO, StringIO
    from zipfile import ZipFile

    tables = []
    for pin, length in ((pins[0], 8), (pins[2], 6)):
        rows = {}
        with ZipFile(BytesIO(checked(pin).read_bytes())) as archive:
            member, = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            csv_rows = list(csv.reader(StringIO(archive.read(member).decode("utf-8-sig"))))
        assert any([v.strip() for v in row[1:]] == ["Mkt-RF", "SMB", "HML", "RF"] for row in csv_rows)
        sentinels = {Fraction("-99.99"), Fraction("-999")}
        for row in csv_rows:
            if len(row) != 5 or not row[0].strip().isdigit() or len(row[0].strip()) != length:
                continue
            number = Fraction(row[1 if length == 8 else 4].strip())
            rows[row[0].strip()] = ({"market_valid": number not in sentinels} if length == 8
                                    else {"rf": number if number not in sentinels else None})
        tables.append(rows)
    return tables


def run(period, limit, start=0):
    clock_path = ROOT / "handoff/市场参考五项时点对账.json"
    plan = json.loads(clock_path.read_text())
    window = next(row for row in plan["periods"] if row["period"] == period)
    roster = ROOT / "runs" / f"pilot6-{period}-delayed-v1/raw_factors.csv"
    assert hash_file(roster) == window["roster_sha256"]
    with roster.open(newline="") as stream:
        ids = sorted({int(row["security_id"].split(":")[1]) for row in csv.DictReader(stream)})
    assert len(ids) == 400 and 0 <= start < start + limit <= 400
    ids = ids[start:start + limit]
    symbols = [f"SHARADAR:{pid}" for pid in ids]
    out = ROOT / "runs" / f"reference5-{period}-offset{start}-n{limit}"
    unresolved = out.with_name(out.name + "-unresolved")
    existing = out if out.exists() else unresolved
    if existing.exists():
        receipt = json.loads((existing / "receipt.json").read_text())
        assert receipt["roster_sha256"] == window["roster_sha256"] and receipt["clock_plan_sha256"] == hash_file(clock_path)
        assert receipt["raw_sha256"] == hash_file(existing / "raw.jsonl")
        return receipt
    bridge, runtime, monthly, calendar, pins, mask = load_references()
    first = date.fromisoformat(window["windows"]["12"]["first_return_base_session"])
    last = date.fromisoformat(window["windows"]["12"]["last_session"])
    sessions = [(d, close, following[1]) for (d, close), following in pairwise(calendar) if first <= d <= last]
    assert len(sessions) == window["windows"]["12"]["dependency_sessions"]
    cutoff = datetime.fromisoformat(window["archive_cutoff"])
    assert sessions[-1][2] == cutoff
    store = pilot_inputs.daily_store()
    reader_path = store.parent / "daily_store.py"
    reader_hash = hash_file(reader_path)
    quote_reader = load_module("_workspace_reference5_prices", reader_path)
    quotes = pd.concat([quote_reader.read_security(store, native, start=first, end=last, signal_at=cutoff,
                                                  columns=["close", "closeadj", "volume"]) for native in ids],
                       ignore_index=True)
    assert reader_hash == hash_file(reader_path)
    assert not quotes.duplicated(["security_id", "date"]).any()
    quote_rows = {(row.security_id, row.date): row for row in quotes.itertuples(index=False)}
    schedule = {"period_id": period, "score_at": cutoff.isoformat(), "output_ids": symbols}
    ctx = contract_context(bridge, runtime, mask, monthly, schedule, sessions, symbols, quote_rows)
    daily_ref, rf_ref = read_reference_independently(pins)
    assert all(daily_ref[d.replace("-", "")]["market_valid"] == r["market_nonmissing"] for d, r in ctx.ff.items())
    assert all(rf_ref[m]["rf"] is None if r["value"] is None else float(rf_ref[m]["rf"]) == r["value"] for m,r in ctx.rf.items())
    definitions = {sid: spec for sid, spec in registry() if spec["family"] == "REFERENCE5"}
    corrected_source, corrected_version, correction_hash = bind_current_price_high(runtime)
    rows, problems = [], []
    for sid in sorted(definitions):
        req = runtime.request(sid)
        version = definitions[sid]["current_version"]
        if sid == corrected_source:
            assert version == corrected_version and req["project_version"] == definitions[sid]["prior_version"]
        else:
            assert req["project_version"] == version
        width = plan["source_windows"][sid]["months"]
        year, month = divmod(int(period[:4]) * 12 + int(period[4:]) - width, 12)
        begin = f"{year:04d}{month + 1:02d}"
        kind = sid.rsplit(":", 1)[-1]
        for row in runtime.c.calculate(req, ctx)["rows"]:
            expected, selected, exclusions = independent_value(kind, period, begin, row["security_id"], sessions,
                                                              quote_rows, daily_ref, rf_ref)
            got = row["raw"]
            passed = (row["status"] == ("NULL" if expected is None else "VALID")
                      and ((got is None and expected is None) or (got is not None and expected is not None
                           and math.isclose(got, expected, rel_tol=1e-10, abs_tol=1e-12))))
            passed &= row["selected_rows"] == selected and Counter(e["reason"] for e in row["excluded"]) == exclusions
            if not passed:
                problems.append({"source": sid, "security_id": row["security_id"], "producer_status": row["status"],
                                 "producer_selected": row["selected_rows"], "independent_selected": selected})
            assert row["signal_available_at"] == schedule["score_at"] and not row["strict_PIT_proven"]
            assert row["latest_dependency_available_at"] == schedule["score_at"]
            rows.append({**row, "component_id": "raw", "project_version": version,
                         "independent_reference_passed": passed})
    assert {(r["source_id"], r["security_id"]) for r in rows} == set((s, n) for s in definitions for n in symbols)
    assert len(rows) == 5 * limit
    output = out if not problems else unresolved
    assert not output.exists()
    with TemporaryDirectory(dir=out.parent, prefix=".reference5-") as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        with (stage / "raw.jsonl").open("w") as f:
            for row in rows:
                f.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        if problems:
            (stage / "unresolved.json").write_text(json.dumps(problems, ensure_ascii=False, indent=2) + "\n")
        receipt = {"period": period, "keys": len(rows), "keys_verified": len(rows) - len(problems),
                   "counts": dict(Counter(r["status"] for r in rows)), "offset": start, "securities": limit,
                   "archive_cutoff": schedule["score_at"], "roster_sha256": window["roster_sha256"],
                   "clock_plan_sha256": hash_file(clock_path), "source_pins": pins,
                   "current_price_high_correction_sha256": correction_hash,
                   "typed_store_manifest_sha256": hash_file(store / "manifest.json"), "reader_sha256": reader_hash,
                   "raw_sha256": hash_file(stage / "raw.jsonl"), "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(output)
    return receipt


def shard_ranges(period):
    # January's first 20 were independently checked before the cohort run.
    if period == "202501":
        return [(0, 20), (20, 80), (100, 100), (200, 100), (300, 100)]
    return [(offset, 100) for offset in range(0, 400, 100)]


def whole_cohort(period):
    specs = {sid: spec["current_version"] for sid, spec in registry() if spec["family"] == "REFERENCE5"}
    roster = ROOT / "runs" / f"pilot6-{period}-delayed-v1/raw_factors.csv"
    with roster.open(newline="") as stream:
        targets = {r["security_id"] for r in csv.DictReader(stream)}
    assert len(targets) == 400 and len(specs) == 5
    expected = {(sid, native) for sid in specs for native in targets}
    counts, shards = Counter(), []
    verified = set()
    pending_shards = []
    for start, limit in shard_ranges(period):
        pressure = int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"]))
        if pressure > 1:
            raise SystemExit(f"Resume reference cohort when memory pressure falls ({period})")
        folder = ROOT / "runs" / f"reference5-{period}-offset{start}-n{limit}"
        r = run(period, limit, start)
        if r["keys_verified"] != r["keys"]:
            pending_shards.append(str(folder.with_name(folder.name + "-unresolved").relative_to(ROOT)))
            continue
        raw = folder / "raw.jsonl"
        assert hash_file(raw) == r["raw_sha256"] and hash_file(roster) == r["roster_sha256"]
        observed = Counter()
        with raw.open() as stream:
            for row in map(json.loads, stream):
                key = row["source_id"], row["security_id"]
                assert key in expected and key not in verified and row["independent_reference_passed"]
                assert row["project_version"] == specs[key[0]] and row["period_id"] == period
                assert row["signal_available_at"] == r["archive_cutoff"] and not row["strict_PIT_proven"]
                assert (row["status"] == "VALID") == (row["raw"] is not None)
                observed[row["status"]] += 1
                verified.add(key)
        assert observed == r["counts"] and observed.total() == limit * 5
        counts.update(observed)
        path = folder / "receipt.json"
        shards.append({"receipt": str(path.relative_to(ROOT)), "sha256": hash_file(path)})
    if pending_shards:
        return {"period": period, "keys_verified_in_clear_shards": len(verified),
                "pending_shards": pending_shards, "wait": "UNRESOLVED_SHARD"}
    assert verified == expected
    result = {"period": period, "keys": len(expected), "keys_verified": len(verified), "counts": dict(counts),
              "roster_sha256": hash_file(roster), "shards": shards, "actual_historical_publication_verified": False}
    path = ROOT / "runs" / f"reference5-{period}-month-receipt.json"
    if path.exists():
        assert json.loads(path.read_bytes()) == result
        return result
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as staged:
        json.dump(result, staged, ensure_ascii=False, indent=2)
        staged.write("\n")
    Path(staged.name).replace(path)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--period", default="202501")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--offset", type=int, default=0)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--whole-month", action="store_true")
    mode.add_argument("--full-window", action="store_true")
    args = parser.parse_args()
    if args.whole_month or args.full_window:
        periods = [f"{year}{month:02d}" for year in range(2021, 2026) for month in range(1, 13)] if args.full_window else [args.period]
        if args.full_window:
            periods.remove("202501")
            periods.insert(0, "202501")
        failed = False
        for period in periods:
            summary = whole_cohort(period)
            failed |= bool(summary.get("wait"))
            print({k: v for k, v in summary.items() if k != "shards"}, flush=True)
        raise SystemExit(int(failed))
    receipt = run(args.period, args.limit, args.offset)
    print({k: receipt[k] for k in ("period", "keys", "keys_verified", "counts")})
    raise SystemExit(int(receipt["keys_verified"] != receipt["keys"]))
