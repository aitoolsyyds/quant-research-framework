"""Run and independently compare the six dynamics with no transverse rank."""

import argparse
from collections import Counter
from fractions import Fraction
import gzip
import json
from math import isclose, isfinite, sqrt
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from price43_finite_cohort import FIELDS, prepare
from price74_prefix_cohort import SCOPE as DAILY_SCOPE
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import STAGE, load_module


IDS = ("006", "023", "026", "035", "053", "054")
PREFILL = 32
WORKSPACE = STAGE / "C_REAL动态截面34接入_v47"
CLOSEOUT = ROOT / "handoff/日频技术265项Section总对账.json"


def ranked(values):
    if None in values:
        return None
    order = sorted(values)
    last = values[-1]
    matches = [i for i, x in enumerate(order, start=1) if x == last]
    return Fraction(matches[0] + matches[-1], len(order) * 2)


def corr(x, y):
    if None in x or None in y:
        return None
    mean_x, mean_y = sum(x) / len(x), sum(y) / len(y)
    left = [v - mean_x for v in x]
    right = [v - mean_y for v in y]
    squared = sum(a * a for a in left) * sum(b * b for b in right)
    return float(sum(a * b for a, b in zip(left, right, strict=True))) / sqrt(float(squared)) if squared else None


def independent(sid, inputs, t):
    high, low, close, opened, volume = (inputs[f] for f in ("high", "low", "close", "open", "volume"))
    if sid == "006":
        r = corr(opened[t-9:t+1], volume[t-9:t+1])
        return -r if r is not None else None
    if sid == "023":
        group = high[t-19:t+1]
        return None if None in group else group[-3] - group[-1] if 20 * group[-1] > sum(group) else 0
    if sid == "026":
        high_ranks = [ranked(high[i-4:i+1]) for i in range(t-6, t+1)]
        volume_ranks = [ranked(volume[i-4:i+1]) for i in range(t-6, t+1)]
        corrs = [corr(high_ranks[k:k+5], volume_ranks[k:k+5]) for k in range(3)]
        return None if None in corrs else -max(corrs)
    if sid == "035":
        typical = [c + h - l if None not in (c, h, l) else None
                   for c, h, l in zip(close[t-15:t+1], high[t-15:t+1], low[t-15:t+1], strict=True)]
        returns = [b / a - 1 if a is not None and b is not None else None
                   for a, b in zip(close[t-32:t], close[t-31:t+1], strict=True)]
        a, b, c = ranked(volume[t-31:t+1]), ranked(typical), ranked(returns)
        return None if None in (a, b, c) else a * (1 - b) * (1 - c)
    if sid == "053":
        values = []
        for i in (t-9, t):
            c, l, h = close[i], low[i], high[i]
            values.append(None if None in (c, l, h) or c == l else 2 - (h - l) / (c - l))
        return None if None in values else values[0] - values[1]
    c, l, h, o = close[t], low[t], high[t], opened[t]
    return None if None in (c, l, h, o) or l == h else (c - l) * (o / c) ** 5 / (l - h)


def read(path):
    return json.loads(path.read_bytes())


def run(period, offset, count):
    assert read(CLOSEOUT)["arithmetic_or_source_rows_all_accounted"] is True
    index_path = ROOT / "handoff/527全量组件与复用索引.json"
    index = read(index_path)
    versions = {r["source_id"].split(":")[1]: r["current_version"] for r in index["components_and_reuse_axes"]
                if r["family"] == "DYNAMIC34" and r["official_reuse_axis"] == "daily6"}
    assert set(versions) == set(IDS)
    plan = read(DAILY_SCOPE)
    roster, roster_hash, roster_period, roster_clock = daily_price_roster(period)
    window = plan["months"][period]
    assert roster_hash == window["roster_sha256"] and roster_period == window["roster_period"]
    assert count > 0 and offset >= 0
    natives = roster[offset:offset+count]
    assert len(natives) == count
    out = ROOT / "runs" / f"dynamic6-window-{period}-offset{offset}-n{count}"
    if out.exists():
        receipt = read(out / "receipt.json")
        assert receipt["raw_sha256"] == hash_file(out / "raw.jsonl.gz")
        assert receipt["roster_sha256"] == roster_hash and receipt["daily_scope_sha256"] == hash_file(DAILY_SCOPE)
        return receipt

    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    start = grid.index(next(d for d in grid if d.isoformat() == window["first_session"]))
    end = grid.index(next(d for d in grid if d.isoformat() == window["last_session"]))
    assert start >= PREFILL and roster_clock <= ready[grid[start]]
    days = grid[start-PREFILL:end+1]
    target = days[PREFILL:]
    assert len(target) == window["sessions"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = typed_quotes(natives, days[0], days[-1], manifest, FIELDS)
    for _ in archive_grid(natives, days, {d: cal[d][1] for d in days}, ready, quotes, manifest["snapshot_id"]):
        pass
    pinned = load_module("_dynamic6_runtime", WORKSPACE / "runtime.py").Runtime()
    for sid in IDS:
        assert pinned.c.request(f"FORMULAIC101:{sid}")["project_version"] == versions[sid]
    all_states, per_source = Counter(), {sid: Counter() for sid in IDS}
    with TemporaryDirectory(dir=out.parent, prefix=".dynamic6-") as temp:
        staged = Path(temp) / "result"
        staged.mkdir()
        output = staged / "raw.jsonl.gz"
        with gzip.open(output, "wt", encoding="utf-8", compresslevel=3) as stream:
            for native in natives:
                pid = f"SHARADAR:{native}"
                inputs = {field: [Fraction(v) if (v := prepare(quotes.get((native, d)), field)) is not None
                                  else None for d in days] for field in FIELDS}
                signal, dependencies = 0, set()

                def leaf(who, t, field):
                    assert who == pid and 0 <= t <= signal
                    assert ready[days[t]] <= ready[days[signal]]
                    dependencies.add((days[t], field))
                    return inputs[field][t]

                # An unintended rank call fails rather than inventing a reference pool.
                ctx = SimpleNamespace(ids=[pid], cal=days, dto={"pools": [{"members": []}] * len(days)}, leaf=leaf)
                for sid in IDS:
                    access, short = pinned.c.daily(ctx, f"FORMULAIC101:{sid}", PREFILL)
                    assert short == sid
                    for i, day in enumerate(target, start=PREFILL):
                        signal = i
                        dependencies.clear()
                        observed = access.value(sid, pid, i)
                        expected = independent(sid, inputs, i)
                        assert dependencies
                        raw = float(observed) if observed is not None else None
                        oracle = float(expected) if expected is not None else None
                        if raw is None and oracle is None:
                            state = "SOURCE_NULL_OR_UNDEFINED"
                        elif raw is not None and oracle is not None and isfinite(raw) and isfinite(oracle) and isclose(
                                raw, oracle, rel_tol=1e-10, abs_tol=1e-12):
                            state = "FINITE"
                        else:
                            state = "HELD_INDEPENDENT_DISAGREEMENT"
                        row = {"source_id": f"FORMULAIC101:{sid}", "security_id": pid, "period_id": day.isoformat(),
                               "component_id": "raw", "raw": raw if state == "FINITE" else None, "state": state,
                               "signal_available_at": ready[day].isoformat(), "project_version": versions[sid],
                               "latest_input_available_at": max(ready[d] for d, _ in dependencies).isoformat(),
                               "observed": raw if state == "HELD_INDEPENDENT_DISAGREEMENT" else None,
                               "independent": oracle if state == "HELD_INDEPENDENT_DISAGREEMENT" else None}
                        stream.write(json.dumps(row, allow_nan=False, ensure_ascii=False) + "\n")
                        all_states[state] += 1
                        per_source[sid][state] += 1
        total = count * len(target) * len(IDS)
        assert all_states.total() == total
        receipt = {"period": period, "offset": offset, "securities": count, "keys": total, "states": all_states,
                   "by_source": per_source, "roster_sha256": roster_hash, "snapshot_id": manifest["snapshot_id"],
                   "daily_scope_sha256": hash_file(DAILY_SCOPE), "day_section_closeout_sha256": hash_file(CLOSEOUT),
                   "registry_index_sha256": hash_file(index_path), "raw_sha256": hash_file(output),
                   "actual_historical_publication_verified": False}
        (staged / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        staged.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("month")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=8)
    args = parser.parse_args()
    result = run(args.month, args.offset, args.count)
    print({"keys": result["keys"], "states": result["states"]})
