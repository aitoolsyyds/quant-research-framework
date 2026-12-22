"""Compute the 43 remaining Qlib/Formulaic expression indicators and check each key."""

import argparse
from collections import Counter
from datetime import date
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from finite_expression_oracle import formulaic_endpoint, qlib_endpoint, wvma
from price6_corrections_cohort import verify_gate
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import MASK, WorkspaceRuntime


KINDS = {"quick3", "close_series", "rsqr", "qlib26"}
FIELDS = ("open", "high", "low", "close", "volume")
LOOKBACK = 199


def prepare(quote, field):
    if quote is None or quote["field_issue_mask"] & MASK[field]:
        return None
    value = quote[field]
    return value if value is not None and math.isfinite(value) and (value > 0 or field == "volume" and value == 0) else None


def frozen_series(rt, sid, kind, inputs):
    params = rt.f.ROUTES[sid]["parameters"]
    if kind == "rsqr":
        stable = rt.f.named("rsqr")
        values = inputs["close"]
        return [stable.point(values, params["parameter"], i)["raw"] for i in range(len(values))]
    if sid == "QLIB::WVMA" and "WVMA_EXACT" in rt.f.ROUTES[sid]["project_version"]:
        return rt.f.named("wvma").evaluate(inputs, params["parameter"])
    floats = {f: [math.nan if v is None else v for v in column] for f, column in inputs.items()}
    if kind == "close_series":
        module = rt.f.named("close")
        if sid.startswith("QLIB::"):
            return module.qlib_series(params, floats["close"])
        return module.formulaic_series(sid, floats["close"])
    stable = "STABLE_CORR" in rt.f.ROUTES[sid]["project_version"]
    return rt.f.named("qlib26").evaluate(params["formula"], floats, stable_corr=stable)[0]


def expected_value(sid, params, inputs, index):
    if sid.startswith("FORMULAIC101:"):
        return formulaic_endpoint(sid, inputs, index)
    if sid == "QLIB::WVMA":
        return wvma(inputs, index, params["parameter"])
    return qlib_endpoint(params["formula"], inputs, index)


def run(period, offset, count, *, calibration=False):
    closeout = verify_gate()
    scope_path = ROOT / "handoff/余下158项日频范围与种子.json"
    scope = json.loads(scope_path.read_bytes())
    specs = {s: r for s, r in scope["sources"].items()
             if r.get("kernel_kind") in KINDS and r["route"] == "EXISTING_NATIVE"}
    assert len(specs) == 43 and all(len(r["components"]) == 1 for r in specs.values())
    roster, roster_pin, roster_period, roster_clock = daily_price_roster(period)
    ids = roster[offset:offset + count]
    assert 0 <= offset < 400 and len(ids) == count and count > 0
    window = scope["months"][period]
    assert roster_pin == window["roster_sha256"] and roster_period == window["roster_period"]
    out = ROOT / "runs" / f"price43-expressions-{period}-offset{offset}-n{count}"
    if out.exists():
        rec = json.loads((out / "receipt.json").read_bytes())
        assert rec["raw_sha256"] == hash_file(out / "raw.jsonl.gz") and rec["scope_sha256"] == hash_file(scope_path)
        return rec

    cal = pilot_inputs.calendar()
    all_days = sorted(cal)
    ready = pilot_inputs.delivery_index(all_days, cal)
    begin, end = (all_days.index(date.fromisoformat(window[k])) for k in ("first_session", "last_session"))
    assert begin >= LOOKBACK and roster_clock <= ready[all_days[begin]]
    days = all_days[begin - LOOKBACK:end + 1]
    targets = all_days[begin:end + 1]
    assert len(targets) == window["sessions"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == scope["snapshot_id"]
    checked = typed_quotes(ids, days[0], days[-1], manifest, FIELDS)
    rt = WorkspaceRuntime()
    for sid, spec in specs.items():
        assert rt.f.ROUTES[sid]["project_version"] == spec["definition_version"]
        assert rt.f.ROUTES[sid]["route_id"] == spec["workspace_frozen_route"]
    states, by_source, compatibility = Counter(), {s: Counter() for s in specs}, 0

    with TemporaryDirectory(dir=out.parent, prefix=".price43-expressions-") as temporary:
        stage = Path(temporary) / "result"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for native in ids:
                security = f"SHARADAR:{native}"
                records = list(archive_grid([native], days, {d: cal[d][1] for d in days}, ready,
                                            checked, scope["snapshot_id"]))
                for row in records:
                    if row["volume"] == 0:
                        row["volume_purpose_quality_ready"] = True
                ctx = rt.context(records)
                ctx.x["snapshot"] = scope["snapshot_id"]
                schedules = [{"index": i, "period_id": day.isoformat(), "signal_at": ready[day].isoformat(),
                              "output_ids": [security]} for i, day in enumerate(targets, start=LOOKBACK)]
                ctx.x["schedules"] = schedules
                inputs = {f: [prepare(checked.get((native, d)), f) for d in days] for f in FIELDS}
                for sid, spec in specs.items():
                    kind = spec["kernel_kind"]
                    params = rt.f.ROUTES[sid]["parameters"]
                    if kind == "quick3":
                        rows = rt.execute(sid, ctx)
                        actual = {r["period_id"]: (r["status"], r["raw"]) for r in rows}
                        assert len(actual) == len(targets) and all(r["project_version"] == spec["definition_version"] for r in rows)
                    else:
                        values = frozen_series(rt, sid, kind, inputs)
                        assert len(values) == len(days)
                        actual = {q["period_id"]: ("SOURCE_NULL" if values[q["index"]] is None else "FINITE",
                                                  values[q["index"]]) for q in schedules}
                        if calibration:
                            ctx.x["schedules"] = [schedules[i] for i in sorted({0, len(schedules) // 2, len(schedules) - 1})]
                            for r in rt.execute(sid, ctx):
                                state, value = actual[r["period_id"]]
                                assert r["status"] == state and r["project_version"] == spec["definition_version"]
                                assert value is None and r["raw"] is None or math.isclose(value, r["raw"], rel_tol=1e-9, abs_tol=1e-10)
                                compatibility += 1
                            ctx.x["schedules"] = schedules
                    for q in schedules:
                        state, value = actual[q["period_id"]]
                        expected = expected_value(sid, params, inputs, q["index"])
                        matched = (state == "SOURCE_NULL" and expected is None and value is None or
                                   state == "FINITE" and expected is not None and value is not None and
                                   math.isclose(value, expected, rel_tol=1e-8, abs_tol=1e-10))
                        row = {"source_id": sid, "component_id": spec["components"][0], "security_id": security,
                               "period_id": q["period_id"], "signal_available_at": q["signal_at"],
                               "project_version": spec["definition_version"],
                               "raw": value if matched else None,
                               "state": state if matched else "HELD_INDEPENDENT_DISAGREEMENT"}
                        if not matched:
                            row.update(observed=[state, value], independent=expected)
                        states[row["state"]] += 1
                        by_source[sid][row["state"]] += 1
                        stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        assert states.total() == len(specs) * len(targets) * count
        receipt = {"period": period, "offset": offset, "securities": count, "keys": states.total(),
                   "states": dict(states), "by_source": by_source, "roster_sha256": roster_pin,
                   "scope_sha256": hash_file(scope_path), "candle_closeout_sha256": closeout,
                   "frozen_endpoint_compatibility_pairs": compatibility,
                   "raw_sha256": hash_file(raw), "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=25)
    parser.add_argument("--calibration", action="store_true")
    args = parser.parse_args()
    result = run(args.period, args.offset, args.count, calibration=args.calibration)
    print(json.dumps({k: v for k, v in result.items() if k != "by_source"}, ensure_ascii=False), flush=True)
