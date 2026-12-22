"""Calculate and independently reconcile the six current daily technical corrections."""

import argparse
from collections import Counter
from datetime import date
from fractions import Fraction
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.engine import native_modules
from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import MASK, WorkspaceRuntime


CLOSE = ("FORMULAIC101:046", "FORMULAIC101:049", "FORMULAIC101:051")
EXTREMA = {"QLIB::IMAX": ("high",), "QLIB::IMIN": ("low",), "QLIB::IMXD": ("high", "low")}
SOURCES = (*CLOSE, *EXTREMA)


def independent(sid, window):
    if sid in CLOSE:
        values = window["close"]
        if None in values:
            return "SOURCE_NULL", None
        latest, lag1, lag10, lag20 = map(Fraction, (values[-1], values[-2], values[-11], values[0]))
        slope = (lag20 - 2 * lag10 + latest) / 10
        if sid == "FORMULAIC101:046":
            value = -1 if slope > Fraction(1, 4) else 1 if slope < 0 else lag1 - latest
        else:
            cutoff = Fraction(-1, 10) if sid.endswith("049") else Fraction(-1, 20)
            value = 1 if slope < cutoff else lag1 - latest
        return "FINITE", float(value)
    fields = EXTREMA[sid]
    if any(None in window[field] for field in fields):
        return "HELD", None
    positions = {}
    for field in fields:
        signed = -1 if field == "high" else 1
        positions[field] = min((signed * value, i) for i, value in enumerate(window[field], 1))[1]
    numerator = positions[fields[0]] if len(fields) == 1 else positions["high"] - positions["low"]
    return "FINITE", numerator / 5


def typed_value(quote, field, cutoff):
    if quote is None or quote["field_issue_mask"] & MASK[field]:
        return None
    assert quote["available_at"] <= cutoff
    value = quote[field]
    return value if value is not None and math.isfinite(value) and value > 0 else None


def verify_gate():
    path = ROOT / "handoff/61项蜡烛图Section明细对账.json"
    gate = json.loads(path.read_bytes())
    assert gate["covered_keys"] == gate["verified_keys"] == gate["target_keys"] == 30622000
    assert len(gate["receipt_sha256"]) == 962 and not gate["missing_keys_by_month"]
    assert gate["exception_evidence"]["unresolved"] == 0
    return hash_file(path)


def run(period, offset, count):
    candle_pin = verify_gate()
    scope_path = ROOT / "handoff/余下158项日频范围与种子.json"
    scope = json.loads(scope_path.read_bytes())
    versions = {sid: scope["sources"][sid] for sid in SOURCES}
    assert all(spec["required_execution_path"] == "CURRENT_CORRECTION_ENTRY_POINT"
               and len(spec["components"]) == 1 for spec in versions.values())
    roster, roster_sha, previous_month, roster_clock = daily_price_roster(period)
    assert roster_sha == scope["months"][period]["roster_sha256"]
    assert previous_month == scope["months"][period]["roster_period"]
    ids = roster[offset:offset + count]
    assert len(ids) == count and 0 <= offset < 400 and count > 0
    out = ROOT / "runs" / f"price6-current-corrections-{period}-offset{offset}-n{count}"
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_bytes())
        assert receipt["raw_sha256"] == hash_file(out / "raw.jsonl.gz")
        assert receipt["roster_sha256"] == roster_sha and receipt["scope_sha256"] == hash_file(scope_path)
        return receipt

    cal = pilot_inputs.calendar()
    all_days = sorted(cal)
    ready = pilot_inputs.delivery_index(all_days, cal)
    window = scope["months"][period]
    begin, end = (all_days.index(date.fromisoformat(window[k])) for k in ("first_session", "last_session"))
    assert begin >= 20 and roster_clock <= ready[all_days[begin]]
    days = all_days[begin - 20:end + 1]
    targets = all_days[begin:end + 1]
    assert len(targets) == window["sessions"]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == scope["snapshot_id"]
    quotes = typed_quotes(ids, days[0], days[-1], manifest, ("close", "high", "low"))
    close_clocks = {d: cal[d][1] for d in days}
    ctx = WorkspaceRuntime().context(list(archive_grid(ids, days, close_clocks, ready, quotes, scope["snapshot_id"])))
    ctx.x["snapshot"] = scope["snapshot_id"]
    states, by_source = Counter(), {sid: Counter() for sid in SOURCES}

    with TemporaryDirectory(dir=out.parent, prefix=".price6-corrections-") as temporary:
        stage = Path(temporary) / "result"
        stage.mkdir()
        raw = stage / "raw.jsonl.gz"
        with native_modules() as (_, _, _, current), gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for i, day in enumerate(targets, start=20):
                cutoff = ready[day]
                q = {"index": i, "period_id": day.isoformat(), "signal_at": cutoff.isoformat()}
                for pid in ids:
                    security = f"SHARADAR:{pid}"
                    for sid, spec in versions.items():
                        ctx.reset(security, q)
                        calculated = current.calculate_corrected(sid, ctx)
                        assert calculated["project_version"] == spec["definition_version"]
                        fields = ("close",) if sid in CLOSE else EXTREMA[sid]
                        size = 21 if sid in CLOSE else 5
                        price_window = {f: [typed_value(quotes.get((pid, d)), f, cutoff)
                                            for d in days[i - size + 1:i + 1]] for f in fields}
                        expected_state, expected_value = independent(sid, price_window)
                        state, value = calculated["status"], calculated["raw"]
                        assert ctx.latest is None or ctx.latest <= cutoff
                        matches = expected_state == state and (
                            expected_value is None and value is None or
                            expected_value is not None and value is not None and
                            math.isclose(value, expected_value, rel_tol=1e-12, abs_tol=1e-12))
                        row = {"source_id": sid, "security_id": security, "period_id": q["period_id"],
                               "component_id": spec["components"][0], "signal_available_at": q["signal_at"],
                               "project_version": spec["definition_version"], "reason": calculated.get("reason", "VALUE"),
                               "raw": value if matches else None,
                               "state": state if matches else "HELD_INDEPENDENT_DISAGREEMENT"}
                        if not matches:
                            row.update(observed=[state, value], independent=[expected_state, expected_value])
                        states[row["state"]] += 1
                        by_source[sid][row["state"]] += 1
                        stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        assert states.total() == len(SOURCES) * count * len(targets)
        receipt = {"period": period, "offset": offset, "securities": count, "states": dict(states),
                   "by_source": by_source, "keys": states.total(), "roster_sha256": roster_sha,
                   "scope_sha256": hash_file(scope_path), "candle_closeout_sha256": candle_pin,
                   "raw_sha256": hash_file(raw), "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        stage.rename(out)
    assert hash_file(out / "raw.jsonl.gz") == receipt["raw_sha256"]
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=50)
    args = parser.parse_args()
    print(json.dumps(run(args.period, args.offset, args.count), ensure_ascii=False), flush=True)
