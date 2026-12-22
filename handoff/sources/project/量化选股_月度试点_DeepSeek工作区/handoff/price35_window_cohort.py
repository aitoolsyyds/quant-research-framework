"""Compare the 35 remaining finite technical kernels to their pinned independent formulas."""

import argparse
from collections import Counter
from datetime import date
from decimal import Decimal
import fcntl
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from price43_finite_cohort import FIELDS, prepare
from price6_corrections_cohort import verify_gate
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import STAGE, WorkspaceRuntime, load_module


V3 = "A_OHLCV与递归组件_v3"
V5 = "A_复合时序与Hilbert组件_v5"
V6 = "A_剩余18与非close接口_v6"
PINS = {
    V3: ("math_oracle.py", "3b6db698616470e5b54530538cbfc2f6b611ec90d1f6edfc6e4489a6dbe48fd7"),
    V5: ("oracle.py", "d6fa04f53af7e22523cbda578fe673588ecc5057370b2aea2a3d0e74dce9792f"),
    V6: ("oracle.py", "392381e1cba2a3c3167b34c704cb1fff8f72f61b8268e44e7ec116a8ea61b534"),
}
DEPS_PIN = "b5a1e1378ac2488ed985925c65f0b4b3cdb9966a6ee0297d9ad370891bbb1ea7"


def references():
    oracles = {}
    for index, (group, (name, digest)) in enumerate(PINS.items()):
        path = STAGE / group / name
        assert hash_file(path) == digest
        oracles[group] = load_module(f"_price35_math_{index}", path)
    path = STAGE / V3 / "dependencies.py"
    assert hash_file(path) == DEPS_PIN
    return oracles, load_module("_price35_dependencies", path)


def expected(route, inputs, end, oracles, dependencies):
    entry = route["source_entry"]
    group, width = route["group"], entry["container_bars"]
    begin = end - width + 1
    assert begin >= 0
    oracle = oracles[group]
    if group == V3:
        required = dependencies.positions(entry, width)
        columns = {field: inputs[field][begin:end + 1] for field in required}
        if any(columns[field][i] is None for field, positions in required.items() for i in positions):
            return [None] * len(route["outputs"])
        # The dependency pin identifies unused sentinel slots. The independent formula
        # accepts finite input arrays, so put zeros only in slots it never dereferences.
        sanitized = {f: [0.0 if v is None else v for v in values] for f, values in columns.items()}
        return oracle.answer(entry["name"], sanitized, entry["parameters"])
    values = inputs["close"][begin:end + 1]
    if None in values:
        return [None] * len(route["outputs"])
    _, rows = oracle.series(entry["name"], values, entry["parameters"], entry["lookback"], entry["kind"])
    assert len(rows) == 1
    return rows[0]


def equivalent(value, desired):
    if value is None:
        return desired is None
    if desired is None or not desired.is_finite() or not math.isfinite(value):
        return False
    return abs(Decimal(value) - desired) <= Decimal("1e-12") + Decimal("1e-10") * abs(desired)


def run(period, offset, count):
    if len(period) != 6 or not period.isascii() or not period.isdigit():
        raise ValueError("Expected YYYYMM")
    lock_path = ROOT / "runs" / f".price35-{period}-{offset}-{count}.lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return calculate(period, offset, count)


def calculate(period, offset, count):
    gate = verify_gate()
    scope_path = ROOT / "handoff/余下158项日频范围与种子.json"
    plan = json.loads(scope_path.read_bytes())
    specs = {s: r for s, r in plan["sources"].items() if r.get("kernel_kind") == "technical_bulk"}
    assert len(specs) == 35 and sum(len(r["components"]) for r in specs.values()) == 44
    roster, roster_pin, roster_period, roster_clock = daily_price_roster(period)
    ids = roster[offset:offset + count]
    window = plan["months"][period]
    assert len(ids) == count and 0 <= offset < 400 and count > 0
    assert roster_pin == window["roster_sha256"] and roster_period == window["roster_period"]
    out = ROOT / "runs" / f"price35-finite-technical-{period}-offset{offset}-n{count}"
    if out.exists():
        rec = json.loads((out / "receipt.json").read_bytes())
        assert rec["raw_sha256"] == hash_file(out / "raw.jsonl.gz") and rec["scope_sha256"] == hash_file(scope_path)
        return rec

    rt = WorkspaceRuntime()
    routes = {sid: rt.f.ROUTES[sid] for sid in specs}
    for sid, route in routes.items():
        assert route["route_id"] == specs[sid]["workspace_frozen_route"]
        assert route["project_version"] == specs[sid]["definition_version"]
        assert route["outputs"] == specs[sid]["components"]
    lookback = max(r["source_entry"]["container_bars"] for r in routes.values()) - 1
    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    begin, end = (grid.index(date.fromisoformat(window[k])) for k in ("first_session", "last_session"))
    assert begin >= lookback and roster_clock <= ready[grid[begin]]
    days, targets = grid[begin - lookback:end + 1], grid[begin:end + 1]
    assert len(targets) == window["sessions"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = typed_quotes(ids, days[0], days[-1], manifest, FIELDS)
    closes = {d: cal[d][1] for d in days}
    oracles, deps = references()
    states, by_source = Counter(), {sid: Counter() for sid in specs}
    with TemporaryDirectory(dir=out.parent, prefix=".price35-finite-") as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for n in ids:
                security = f"SHARADAR:{n}"
                records = list(archive_grid([n], days, closes, ready, quotes, manifest["snapshot_id"]))
                for row in records:
                    if row["volume"] == 0:
                        row["volume_purpose_quality_ready"] = True
                ctx = rt.context(records)
                ctx.x["snapshot"] = manifest["snapshot_id"]
                ctx.x["schedules"] = [{"index": i, "period_id": day.isoformat(),
                                      "signal_at": ready[day].isoformat(), "output_ids": [security]}
                                     for i, day in enumerate(targets, start=lookback)]
                columns = {f: [prepare(quotes.get((n, day)), f) for day in days] for f in FIELDS}
                for sid, route in routes.items():
                    answer = {day.isoformat(): dict(zip(route["outputs"], expected(route, columns, i, oracles, deps), strict=True))
                              for i, day in enumerate(targets, start=lookback)}
                    seen = set()
                    for output in rt.execute(sid, ctx):
                        day, component = key = output["period_id"], output["component_id"]
                        assert output["security_id"] == security and key not in seen
                        assert output["project_version"] == specs[sid]["definition_version"]
                        assert output["signal_available_at"] == ready[date.fromisoformat(day)].isoformat()
                        seen.add(key)
                        desired, value = answer[day][component], output["raw"]
                        state = output["status"]
                        matched = equivalent(value, desired)
                        if desired is None:
                            matched &= state == "SOURCE_NULL" and value is None
                        elif desired.is_finite():
                            matched &= state == "FINITE"
                        row = {k: output[k] for k in ("source_id", "component_id", "security_id", "period_id",
                                                       "signal_available_at", "project_version", "reason_codes")}
                        row.update(raw=value if matched else None,
                                   state=state if matched else "HELD_INDEPENDENT_DISAGREEMENT")
                        if not matched:
                            row.update(observed=[state, value], expected=None if desired is None else str(desired))
                        states[row["state"]] += 1
                        by_source[sid][row["state"]] += 1
                        stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
                    assert len(seen) == len(targets) * len(route["outputs"])
        assert states.total() == count * len(targets) * 44
        receipt = {"period": period, "offset": offset, "securities": count, "keys": states.total(), "states": states,
                   "by_source": by_source, "roster_sha256": roster_pin, "scope_sha256": hash_file(scope_path),
                   "candle_closeout_sha256": gate, "raw_sha256": hash_file(raw), "independent_pins": PINS,
                   "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args()
    result = run(args.period, args.offset, args.count)
    print(json.dumps({k: v for k, v in result.items() if k != "by_source"}, ensure_ascii=False), flush=True)
