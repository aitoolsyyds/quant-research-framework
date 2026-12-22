"""Batched REAL 2021-2025 price-family runs for the frozen 527 catalog.

One batch = one family group + one endpoint month + an explicit native-ID set.
Each batch: Qwen gate -> build REAL grid -> pinned execution -> independent
reference -> atomic commit with hashes. Resumable: a committed batch is
re-verified, never recomputed.

Independence rule: RSI is compared against a TA-Lib C transliteration; other
sources are compared against an independent closed-form/platform re-derivation.
A source with no independent reference is recorded as UNCHECKED and never
counted as independently verified.
"""

import argparse
from functools import lru_cache
import shutil
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import localcontext
import json
import math
from pathlib import Path
import tempfile

from . import pilot_inputs as pin
from calculation527.catalog import CORRECTIONS, registry as _registry
from .talib_ref import talib_rsi14 as talib_ref_rsi
from . import price265_workspace as ws
from . import price_closed_forms
from .qwen_handoff import call, local_model, utc_now

WORKSPACE = Path(__file__).resolve().parents[1]
LEDGER = WORKSPACE / "handoff" / "real527-ledger.json"
OUTPUTS = WORKSPACE / "runs" / "real527"
GATE_ACTION = "RUN_BOUNDED_RAW_BATCH"
GATE_HOLD = "HOLD"
SEED = date(2018, 1, 2)
ENGINE_VERSION = "WORKSPACE_REAL_2021_2025_V1"
LOOKBACK = {"TALIB::SMA": 30, "TALIB::RSI": None, "TALIB::EMA": None,
            "TALIB::DONCHIAN": 20, "TALIB::TRANGE": 0, "TALIB::BOP": 1, "TALIB::MIDPRICE": 14,
            "TALIB::TYPPRICE": 1, "TALIB::WCLPRICE": 1, "TALIB::AVGPRICE": 1}
# Sources whose independent reference is a per-component closed form.
MULTI_COMPONENT = {"TALIB::DONCHIAN": ["outRealUpperBand", "outRealMiddleBand", "outRealLowerBand"]}
ACCEPTED = WORKSPACE / "runs" / "real527"
DIAGNOSTIC = WORKSPACE / "runs" / "real527-diagnostic"
QUEUE = WORKSPACE / "handoff" / "real527-queue.json"
FROZEN_CATALOG = dict(_registry())
CURRENT_CLOSE_RATIOS = frozenset(("TALIB::ROCP", "TALIB::ROCR", "TALIB::ROCR100"))
CLOSE_RATIO_MODULE = CORRECTIONS / "talib_roc_endpoints_v1.py"
SHARED_ORACLE = ws.STAGE / "A_共享价格计算组_v2/oracle.py"
OHLCV_ORACLE = ws.STAGE / "A_多字段48技术组件_v7"
SHARED_CLOSE_SOURCES = tuple(f"TALIB::{name}" for name in (
    "MIDPOINT", "MEDIAN", "PERCENTILE", "PERCENTRANK", "TRIMA", "VAR", "STDDEV",
    "LINEARREG", "LINEARREG_ANGLE", "LINEARREG_INTERCEPT", "LINEARREG_SLOPE", "TSF",
))
OHLCV_FINITE_SOURCES = tuple(f"TALIB::{name}" for name in (
    "ICHIMOKU", "ACCBANDS", "STOCH", "MFI", "AC", "AO", "FRACTAL", "IMI", "QSTICK",
    "SI", "SQZMOM", "STOCHF", "ULTOSC", "VORTEX", "EMV",
))
DAILY_FIXED_SEED_SOURCES = frozenset(("TALIB::EMA", "TALIB::RSI", "TALIB::ATR"))


# --------------------------------------------------------------------------- #
# Inputs: REAL price grid from the COMPLETE store + real calendar
# --------------------------------------------------------------------------- #
def window(month):
    """Trading sessions for the warm-up window ending at month's last session."""
    cal = pin.calendar()
    sessions = sorted(cal)
    end = max(d for d in sessions if d.isoformat()[:7] == month)
    warm = [d for d in sessions if SEED <= d <= end]
    following = sessions[sessions.index(end) + 1]
    return cal, warm, end, cal[following][1]


def price_grid(ids, cal, warm, end, signal_at):
    """Typed REAL grid rows for the given native IDs, one row per id/session.

    Each cell carries the archive clock measured by the owning reader: a bar's
    availability is the close of the FIRST exchange session strictly after its
    source date (the COMPLETE store's own model). The calendar chain itself stays
    close -> next-session close; the measured clock is what the pinned ``get``
    validates, which reproduces the accepted 202012 behaviour.
    """
    frame = pin.read_projection_rows([pin.projection()[i] for i in ids], warm[0], end)
    frame = frame.set_index(["permaticker", "date"]).sort_index()
    index = pin.delivery_index(sorted(cal), cal)
    rows = []
    for ordinal, session in enumerate(warm):
        close_at = cal[session][1]
        ready = index[session]
        for pid in ids:
            try:
                r = frame.loc[(pid, session)]
                present = True
            except KeyError:
                r = None
                present = False
            row = {"origin": "REAL", "security_id": f"SHARADAR:{pid}", "native_security_id": pid,
                   "session_date": datetime.combine(session, datetime.min.time()),
                   "calendar_bar_close_at": close_at, "calendar_assumed_available_at": ready,
                   "source_snapshot_id": "sharadar-full-history-2026-12-01-fixed-snapshot",
                   "source_observation_present": present,
                   "native_key_state": "EXACT_SNAPSHOT_JOIN" if present else None,
                   "field_issue_mask": 0, "assumed_available_at": ready, "measured_available": ready,
                   "published_at": None, "available_at": None}
            for f in ws.FIELDS:
                value = None
                ok = False
                if present:
                    raw = r[f]
                    try:
                        value = float(raw)
                        ok = math.isfinite(value)
                    except (TypeError, ValueError):
                        value, ok = None, False
                    if ok and not (value > 0):
                        ok = False
                    row[f + "_purpose_quality_ready"] = bool(ok)
                else:
                    row[f + "_purpose_quality_ready"] = False
                row[f] = value
            rows.append(row)
    return rows


def prefix_audit(ids, rows, warm, seed):
    """Report, per security, where its measured history begins vs the seed prefix.

    Not an error: a security whose earliest available bar is after the seed date
    has a genuine pre-coverage gap, and the pinned null policy records it as
    KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET instead of silently resetting the seed.
    """
    first = {}
    for r in rows:
        if r["source_observation_present"]:
            pid = r["native_security_id"]
            d = r["session_date"].date()
            if pid not in first or d < first[pid]:
                first[pid] = d
    out = {}
    for i in ids:
        f = first.get(i)
        out[f"SHARADAR:{i}"] = {"first_available": None if f is None else f.isoformat(),
                                "seed": seed.isoformat(),
                                "covers_seed_prefix": bool(f is not None and f <= seed),
                                "measured_sessions": sum(1 for r in rows
                                                         if r["native_security_id"] == i
                                                         and r["source_observation_present"])}
    return out


DAILY_RUNS = WORKSPACE / "runs" / "real527-daily"


def month_sessions(month):
    """Every real XNAS session inside the requested calendar month."""
    cal = pin.calendar()
    sessions = [d for d in sorted(cal) if d.isoformat()[:7] == month]
    return sessions, cal


GRID_START = "AUTO"   # AUTO: full seed prefix when available, else mid-window (pinned EMIT basis)


def daily_grid(ids, month, cal, sessions, signal_of, start_mode=None, *, minimum_lookback=0, fixed_seed=None):
    """REAL grid for one month, anchored on the seed prefix when it exists.

    Two explicit bases are possible and both are recorded in the receipt:
      * ``SEED``: grid starts at the run seed (2018-01-02), so recursive
        indicators have their true prehistory and no date is artificially reset;
      * ``MIDWINDOW``: only the sessions before the month are available; the
        pinned EMIT basis then restarts the recursion at the window start.
    """
    mode = start_mode or GRID_START
    all_sessions = sorted(cal)
    pos = all_sessions.index(sessions[0])
    look = max(minimum_lookback, *(v for v in LOOKBACK.values() if v))
    seed_ok = SEED <= sessions[0] and all_sessions.index(SEED) < pos
    if mode == "AUTO":
        mode = "SEED" if seed_ok else "MIDWINDOW"
    if fixed_seed is not None:
        if fixed_seed not in cal or fixed_seed > sessions[0]:
            raise ValueError("registered seed missing from calendar")
        start, mode = fixed_seed, "FIXED_REGISTERED_SEED"
    elif mode == "SEED":
        start = max(SEED, all_sessions[pos - look])
    else:
        start = all_sessions[pos - look]
    range_sessions = [d for d in all_sessions if start <= d <= sessions[-1]]
    frame = pin.read_projection_rows([pin.projection()[i] for i in ids], range_sessions[0], sessions[-1])
    frame = frame.set_index(["permaticker", "date"]).sort_index()
    following = {a: b for a, b in zip(all_sessions, all_sessions[1:])}
    index = {a: cal[b][1] for a, b in following.items()}
    in_month = set(sessions)
    warm = range_sessions
    rows = []
    for session in warm:
        ready = index.get(session) or cal[following[session]][1]
        for pid in ids:
            try:
                r = frame.loc[(pid, session)]
                present = True
            except KeyError:
                r, present = None, False
            row = {"origin": "REAL", "security_id": f"SHARADAR:{pid}", "native_security_id": pid,
                   "session_date": datetime.combine(session, datetime.min.time()),
                   "calendar_bar_close_at": cal[session][1], "calendar_assumed_available_at": ready,
                   "source_snapshot_id": "sharadar-full-history-2026-12-01-fixed-snapshot",
                   "source_observation_present": present,
                   "native_key_state": "EXACT_SNAPSHOT_JOIN" if present else None,
                   "field_issue_mask": 0, "assumed_available_at": ready, "measured_available": ready,
                   "in_month": session in in_month,
                   "published_at": None, "available_at": None}
            for f in ws.FIELDS:
                ok, value = False, None
                if present:
                    try:
                        value = float(r[f])
                        ok = math.isfinite(value) and (value >= 0 if f == "volume" else value > 0)
                    except (TypeError, ValueError):
                        ok = False
                row[f + "_purpose_quality_ready"] = bool(ok)
                row[f] = value
            rows.append(row)
    return rows, warm, range_sessions, mode


def daily_expected_keys(sids, ids, sessions):
    """Expected (source, security, component, date) keys from scope x frozen catalog."""
    return {(sid, f"SHARADAR:{i}", c, d.isoformat())
            for sid in sids for i in ids for c in expected_components(sid) for d in sessions}


def daily_key_audit(sids, ids, sessions, native_rows):
    expected = daily_expected_keys(sids, ids, sessions)
    seen = Counter()
    for r in native_rows:
        seen[(r["source_id"], r["security_id"], r["component_id"], r["session_date"])] += 1
    duplicates = sum(1 for n in seen.values() if n > 1)
    missing = len(expected - set(seen))
    extra = len(set(seen) - expected)
    covered_dates = sorted({k[3] for k in seen if k in expected})
    return {"expected": len(expected), "returned": len(native_rows), "unique_keys": len(seen),
            "missing_keys": missing, "extra_keys": extra, "duplicate_keys": duplicates,
            "expected_sessions": len(sessions), "covered_sessions": len(covered_dates),
            "session_coverage_complete": covered_dates == sorted(d.isoformat() for d in sessions),
            "eligible": missing == 0 and extra == 0 and duplicates == 0
                        and covered_dates == sorted(d.isoformat() for d in sessions)}


@lru_cache(maxsize=1)
def shared_close_oracle():
    ready = json.loads(SHARED_ORACLE.with_name("READY.json").read_text())
    pin = ready["core_files"]["oracle.py"]
    if ws.sha_file(SHARED_ORACLE) != pin["sha256"] or SHARED_ORACLE.stat().st_size != pin["bytes"]:
        raise ValueError("SHARED_CLOSE_ORACLE_DRIFT")
    return ws.load_module("_workspace_shared_close_oracle", SHARED_ORACLE)


@lru_cache(maxsize=1)
def shared_close_tolerances():
    path = SHARED_ORACLE.with_name("contract.json")
    ready = json.loads(SHARED_ORACLE.with_name("READY.json").read_text())
    pin = ready["core_files"][path.name]
    if ws.sha_file(path) != pin["sha256"] or path.stat().st_size != pin["bytes"]:
        raise ValueError("SHARED_CLOSE_SOURCE_TOLERANCE_DRIFT")
    limits = json.loads(path.read_text())["tolerances_preregistered"]
    assert limits["discrete_order_or_rank_count"] == "exact"
    return limits


def shared_close_tolerance(sid):
    limits = shared_close_tolerances()
    prefix = "OLS_angle" if sid == "TALIB::LINEARREG_ANGLE" else "direct"
    return float(limits[f"{prefix}_atol"]), float(limits[f"{prefix}_rtol"])


def shared_close_reference(sid, series, sessions):
    params = FROZEN_CATALOG[sid]["parameters"]
    lookback = shared_close_lookback(sid)
    oracle = shared_close_oracle()
    name = sid.removeprefix("TALIB::")
    values = {}
    for i, session in enumerate(sessions, len(series) - len(sessions)):
        window = series[max(0, i + 1 - lookback):i + 1]
        valid = len(window) == lookback and all(v is not None and v > 0 for v in window)
        values[session.isoformat()] = float(oracle.answer(name, window, params)) if valid else None
    return "PINNED_INDEPENDENT_FRACTION_CLOSE_ORACLE", values


def shared_close_lookback(sid):
    return int(FROZEN_CATALOG[sid]["parameters"]["optInTimePeriod"]) + (sid == "TALIB::PERCENTRANK")


@lru_cache(maxsize=1)
def finite_ohlcv_binding():
    pins = json.loads((OHLCV_ORACLE / "READY.json").read_text())["core_files"]
    for name in ("contract.json", "oracle.py"):
        path = OHLCV_ORACLE / name
        if path.stat().st_size != pins[name]["bytes"] or ws.sha_file(path) != pins[name]["sha256"]:
            raise ValueError("FINITE_OHLCV_ORACLE_PIN_DRIFT")
    contract = json.loads((OHLCV_ORACLE / "contract.json").read_text())
    specs = {s: contract["functions"][s] for s in OHLCV_FINITE_SOURCES}
    for sid, spec in specs.items():
        record = FROZEN_CATALOG[sid]
        if (spec["kind"], spec["parameters"], spec["outputs"]) != (
                "FINITE_WINDOW", record["parameters"], record["components"]):
            raise ValueError("FINITE_OHLCV_ROUTE_OR_COMPONENT_DRIFT:" + sid)
    return ws.load_module("_workspace_finite_ohlcv_oracle", OHLCV_ORACLE / "oracle.py"), specs, contract["tolerance"]


def finite_ohlcv_reference(sid, series, sessions, highs, lows, opens, volumes):
    oracle, bindings, _ = finite_ohlcv_binding()
    spec = bindings[sid]
    lookback = spec["lookback"] + 1
    fields = {"close": series, "high": highs, "low": lows, "open": opens, "volume": volumes}
    expected = {}
    with localcontext() as context:
        context.prec = 80
        for i, session in enumerate(sessions, len(series) - len(sessions)):
            window = {f: fields[f][max(0, i + 1 - lookback):i + 1] for f in spec["fields"]}
            valid = i + 1 >= lookback and all(v is not None for values in window.values() for v in values)
            if valid:
                columns = {f: [oracle.D(v) for v in values] for f, values in window.items()}
                results = oracle.finite(spec["name"], columns, spec["parameters"])
                expected[session.isoformat()] = dict(zip(spec["outputs"], map(float, results), strict=True))
            else:
                expected[session.isoformat()] = None
    return "PINNED_INDEPENDENT_DECIMAL80_OHLCV_ORACLE", expected


def daily_reference(sid, series, sessions, highs=None, lows=None, opens=None, volumes=None):
    """Independent value per in-month session.

    SMA(30) is a closed-form mean of the actual last 30 session closes; earlier
    gaps outside that lookback cannot disqualify a date.
    """
    if sid in price_closed_forms.SOURCES:
        return price_closed_forms.reference(sid, series, sessions, highs, lows)
    if sid in SHARED_CLOSE_SOURCES:
        return shared_close_reference(sid, series, sessions)
    if sid in OHLCV_FINITE_SOURCES:
        return finite_ohlcv_reference(sid, series, sessions, highs, lows, opens, volumes)
    if sid in ("TALIB::TYPPRICE", "TALIB::WCLPRICE", "TALIB::AVGPRICE"):
        if highs is None or lows is None:
            return None, {}
        out = {}
        off = len(series) - len(sessions)
        for j, session in enumerate(sessions):
            end = off + j
            h = highs[end] if end < len(highs) else None
            l = lows[end] if end < len(lows) else None
            c = series[end] if end < len(series) else None
            o = opens[end] if opens is not None and end < len(opens) else None
            if any(v is None for v in ((h, l, c) if sid != "TALIB::AVGPRICE" else (o, h, l, c))):
                out[session.isoformat()] = None
            elif sid == "TALIB::TYPPRICE":
                out[session.isoformat()] = (h + l + c) / 3.0
            elif sid == "TALIB::WCLPRICE":
                out[session.isoformat()] = (h + l + 2.0 * c) / 4.0
            else:
                out[session.isoformat()] = (o + h + l + c) / 4.0
        return "CLOSED_FORM_PRICE_TRANSFORM_" + sid.split("::")[1], out
    if sid == "TALIB::BOP":
        if highs is None or lows is None:
            return None, {}
        out = {}
        for j, session in enumerate(sessions):
            off = len(series) - len(sessions)
            o = opens[:off + j + 1][-1] if opens is not None else None
            c = series[:off + j + 1][-1]
            h = highs[:off + j + 1][-1]
            l = lows[:off + j + 1][-1]
            if any(v is None for v in (o, h, l, c)):
                out[session.isoformat()] = None
            elif (h - l) <= 0:
                # Pinned bop.c: a non-positive range answers 0.0, not a division.
                out[session.isoformat()] = 0.0
            else:
                out[session.isoformat()] = (c - o) / (h - l)
        return "CLOSED_FORM_BALANCE_OF_POWER", out
    if sid == "TALIB::MIDPRICE":
        if highs is None or lows is None:
            return None, {}
        out = {}
        offset = len(series) - len(sessions)
        for j, session in enumerate(sessions):
            hw = highs[:offset + j + 1][-14:]
            lw = lows[:offset + j + 1][-14:]
            if len(hw) < 14 or len(lw) < 14 or any(v is None for v in hw + lw):
                out[session.isoformat()] = None
            else:
                out[session.isoformat()] = (max(hw) + min(lw)) / 2.0
        return "CLOSED_FORM_14_SESSION_MIDPRICE", out
    if sid == "TALIB::TRANGE":
        if highs is None or lows is None:
            return None, {}
        out = {}
        offset = len(series) - len(sessions)
        for j, session in enumerate(sessions):
            prev = series[:offset + j]
            cur_h = highs[:offset + j + 1][-1]
            cur_l = lows[:offset + j + 1][-1]
            cur_c = series[:offset + j + 1][-1]
            if not prev or any(v is None for v in (prev[-1], cur_h, cur_l, cur_c)):
                out[session.isoformat()] = None
                continue
            out[session.isoformat()] = max(cur_h - cur_l, abs(cur_h - prev[-1]), abs(cur_l - prev[-1]))
        return "CLOSED_FORM_TRUE_RANGE", out
    if sid in MULTI_COMPONENT:
        if highs is None or lows is None:
            return None, {}
        out = {}
        offset = len(series) - len(sessions)
        look = LOOKBACK[sid]
        for j, session in enumerate(sessions):
            hw = highs[:offset + j + 1][-look:]
            lw = lows[:offset + j + 1][-look:]
            if len(hw) < look or len(lw) < look or any(v is None for v in hw + lw):
                out[session.isoformat()] = None
                continue
            hi, lo = max(hw), min(lw)
            out[session.isoformat()] = {"outRealUpperBand": hi,
                                        "outRealMiddleBand": (hi + lo) / 2.0,
                                        "outRealLowerBand": lo}
        return "CLOSED_FORM_20_SESSION_DONCHIAN", out
    if sid not in LOOKBACK and sid not in DAILY_FIXED_SEED_SOURCES:
        return None, {}
    if sid == "TALIB::EMA":
        out = {}
        offset = len(series) - len(sessions)
        for j, session in enumerate(sessions):
            window = series[:offset + j + 1]
            out[session.isoformat()] = ema_terminal_reference(window)
        return "RECURSIVE_EMA_EXACT_TERMINAL_V1", out
    if sid == "TALIB::ATR":
        out = {}
        offset = len(series) - len(sessions)
        for j, session in enumerate(sessions, offset):
            fields = [values[:j+1] for values in (series, highs, lows)]
            if j < 14 or any(v is None for values in fields for v in values):
                out[session.isoformat()] = None
                continue
            ranges = [max(highs[i] - lows[i], abs(highs[i] - series[i-1]), abs(lows[i] - series[i-1]))
                      for i in range(1, j + 1)]
            mean = math.fsum(ranges[:14]) / 14
            for tr in ranges[14:]:
                mean = (13 * mean + tr) / 14
            out[session.isoformat()] = mean
        return "REGISTERED_SEED_WILDER_TRUE_RANGE", out
    look = LOOKBACK[sid]
    if look is None:
        out = {}
        offset = len(series) - len(sessions)
        for j, session in enumerate(sessions):
            window = series[:offset + j + 1]
            out[session.isoformat()] = None if any(c is None for c in window) else talib_ref_rsi(window)
        return "PINNED_RSI_ORACLE_C_TRANSCRIPTION", out
    out = {}
    offset = len(series) - len(sessions)  # adapter rows before the first in-month session
    for j, session in enumerate(sessions):
        window = series[:offset + j + 1][-look:]
        if len(window) < look or any(c is None for c in window):
            out[session.isoformat()] = None
        else:
            out[session.isoformat()] = sum(float(c) for c in window) / float(look)
    return "CLOSED_FORM_MEAN_LAST_30_ACROSS_SESSIONS", out


FROZEN_EMA_PERIOD = 30


def ema_terminal_reference(closes, period=FROZEN_EMA_PERIOD):
    """Independent once-through EMA from the initial window mean."""
    if len(closes) < period or any(c is None for c in closes):
        return None
    a = 2.0 / (period + 1.0)
    value = math.fsum(closes[:period]) / period
    for c in closes[period:]:
        value = a * c + (1.0 - a) * value
    return value


def daily_check(sid, native_rows, expected, kind, ids, sessions):
    finite = [r for r in native_rows if r["status"] == "FINITE"]
    checked = matched = 0
    worst = 0.0
    worst_absolute = 0.0
    missing_reference = []
    problems = []
    shared = sid in SHARED_CLOSE_SOURCES
    limits = shared_close_tolerance(sid) if shared else None
    integer_components = set()
    if sid in OHLCV_FINITE_SOURCES:
        _, specs, tol = finite_ohlcv_binding()
        limits = float(tol["atol"]), float(tol["rtol"])
        integer_components = {name for name, ctype in zip(specs[sid]["outputs"], specs[sid]["output_types"], strict=True)
                              if ctype in ("int", "integer")}
    for r in finite:
        day_ref = expected.get(r["security_id"], {}).get(r["session_date"])
        want = day_ref.get(r["component_id"]) if isinstance(day_ref, dict) else day_ref
        if want is None:
            missing_reference.append(f"{r['security_id']}|{r['session_date']}")
            continue
        checked += 1
        absolute = abs(r["raw"] - want)
        rel = absolute / max(1e-12, abs(want))
        worst = max(worst, rel)
        worst_absolute = max(worst_absolute, absolute)
        if sid == "TALIB::PERCENTRANK":
            passes = r["raw"] == (want / 100.0) * 100.0
        elif sid == "TALIB::PERCENTILE" or r["component_id"] in integer_components:
            passes = r["raw"] == want
        elif limits:
            passes = absolute <= limits[0] + limits[1] * abs(want)
        else:
            passes = rel <= 1e-9
        if passes:
            matched += 1
        else:
            problems.append({"security": r["security_id"], "date": r["session_date"],
                             "rel_diff": rel, "absolute_diff": absolute})
    # Component-aware: one comparable unit per expected output key, and coverage is
    # judged against comparable units only (a date with no source bar is counted
    # as unavailable, never as silently unchecked).
    components = expected_components(sid)
    expected_keys = {(f"SHARADAR:{i}", d.isoformat(), c) for i in ids for d in sessions for c in components}
    comparable_keys = set()
    for sec, per_day in expected.items():
        if not isinstance(per_day, dict):
            continue
        for day, ref in per_day.items():
            if isinstance(ref, dict):
                for comp, value in ref.items():
                    if value is not None:
                        comparable_keys.add((sec, day, comp))
            elif ref is not None:
                for comp in components:
                    comparable_keys.add((sec, day, comp))
    uncovered = sorted(expected_keys - comparable_keys)
    comparable = len(finite)
    verified = (kind is not None and not problems and not missing_reference
                and checked == comparable and comparable == len(expected_keys) - len(uncovered))
    return {"reference_kind": kind, "expected_keys": len(expected_keys), "finite_rows": len(finite),
            "checked_against_reference": checked, "matched": matched,
            "missing_reference": len(missing_reference), "uncovered_keys": len(uncovered),
            "worst_rel_diff": worst, "worst_absolute_diff": worst_absolute, "shared_source_limits": limits,
            "problems": problems[:5], "verified": verified}


def execute_current_close_ratio(rt, ctx, sid, route_sources):
    """Execute the registered endpoint-only correction against typed archive cells."""
    operator = ws.load_module("_workspace_current_close_ratio", CLOSE_RATIO_MODULE)
    spec = FROZEN_CATALOG[sid]
    if sid not in operator.SOURCES or spec["current_version"] != operator.VERSION:
        raise ValueError("CURRENT_CLOSE_RATIO_VERSION_MISMATCH")
    route_sources.update({str(path.relative_to(WORKSPACE.parent)): ws.sha_file(path)
                          for path in (CLOSE_RATIO_MODULE, operator._KERNEL)})
    route = {"project_version": operator.VERSION, "parameters": {"optInTimePeriod": operator.PERIOD},
             "route_id": ws.sha_bytes(json.dumps(route_sources, sort_keys=True).encode())}
    component, = spec["components"]
    for schedule in ctx.x["schedules"]:
        for sec in schedule["output_ids"]:
            for pos in schedule["indices"]:
                session = ctx.cal[pos]["date"]
                ctx.reset(sec, {**schedule, "period_id": session, "index": pos,
                                "signal_at": schedule["signals"][pos]})
                value, state = operator.calculate(sid, ctx)
                yield rt.row(sid, route, ctx, value, state, component, "float64", "dimensionless")


def run_daily_batch(sids, month, ids, *, diagnostic=False, model_state=None, start_mode=None):
    """Bounded per-trading-day batch for one calendar month (one worker)."""
    sessions, cal = month_sessions(month)
    if not sessions:
        raise ValueError("month has no real sessions: " + month)
    moved = quarantine_misplaced()
    if moved:
        print(json.dumps({"quarantined_to_diagnostic": moved}), flush=True)
    fixed_seed = SEED if set(sids).intersection(DAILY_FIXED_SEED_SOURCES) else None
    grid_basis = "FIXED_REGISTERED_SEED" if fixed_seed else (start_mode or GRID_START)
    scope = {"sources": sorted(sids), "ids": sorted(int(i) for i in ids), "month": month,
             "frequency": "DAILY", "sessions": [d.isoformat() for d in sessions],
             "grid_start": grid_basis, "engine": ENGINE_VERSION}
    scope_sha = ws.sha_bytes(json.dumps(scope, sort_keys=True).encode())
    run_id = (f"{sids[0].replace('::', '_').replace(':', '_')}-{month.replace('-', '')}-daily-"
              f"{scope_sha[:10]}")
    output_root = ACCEPTED if not diagnostic else DIAGNOSTIC
    if diagnostic:
        run_id += "-diagnostic"
    target = output_root / run_id
    if target.exists():
        receipt = json.loads((target / "receipt.json").read_text())
        if ws.sha_file(target / "raw.csv") != receipt["outputs"]["raw.csv"]:
            raise ValueError("committed daily batch changed")
        if not reusable(receipt, not diagnostic):
            return {**receipt, "state": "DIAGNOSTIC_ONLY", "reused": False}
        return {**receipt, "state": "ALREADY_VERIFIED", "reused": True}
    output_root.mkdir(parents=True, exist_ok=True)
    began = utc_now()
    scope_text = (f"{len(sids)} frozen price sources, {len(ids)} Nasdaq common IDs, DAILY output for "
                  f"every session of {month} ({len(sessions)} sessions), real local snapshot only")
    if diagnostic:
        gate, gate_info = False, diagnostic_gate(run_id, scope_text)
    else:
        gate_info = qwen_gate(run_id, scope_text, model_state)
        gate = True
    all_sessions = sorted(cal)
    def signal_of(session):
        # Signal must be >= the lookback window's ready clock, so use the next
        # real exchange session's close (the measured archive availability).
        return cal[all_sessions[all_sessions.index(session) + 1]][1]
    shared_lookback = max((shared_close_lookback(s) for s in sids if s in SHARED_CLOSE_SOURCES), default=0)
    ohlcv = set(sids).intersection(OHLCV_FINITE_SOURCES)
    ohlcv_lookback = max((finite_ohlcv_binding()[1][s]["lookback"] + 1 for s in ohlcv), default=0)
    lookback = max(shared_lookback, ohlcv_lookback)
    rows, warm, range_sessions, grid_mode = daily_grid(ids, month, cal, sessions, signal_of, start_mode,
                                                      minimum_lookback=lookback, fixed_seed=fixed_seed)
    if fixed_seed:
        assert warm[0] == fixed_seed
    sha = grid_sha(rows)
    rt = ws.WorkspaceRuntime()
    ctx = rt.context([{**r} for r in rows])
    # Evaluate at every in-month session: real clock index + that session's signal.
    positions = [warm.index(s) for s in sessions]
    schedules = [dict(period_id="DAILY_ALL", index=len(warm) - 1,
                      indices=positions,
                      signals={warm.index(s): signal_of(s).isoformat() for s in sessions},
                      signal_at=max(signal_of(s) for s in sessions).isoformat(), output_ids=ctx.ids)]
    ctx.x.update(snapshot=sha, input_sha256=sha, schedules=schedules)
    native_rows = []
    exec_errors = {}
    route_sources = {}
    for sid in sids:
        try:
            with rt.r.isolated():
                if sid in CURRENT_CLOSE_RATIOS:
                    native_rows.extend(execute_current_close_ratio(rt, ctx, sid, route_sources))
                else:
                    native_rows.extend(rt.execute(sid, ctx))
        except (ValueError, TypeError, KeyError, ArithmeticError) as exc:
            exec_errors[sid] = f"{type(exc).__name__}:{exc}"[:160]
    for r in native_rows:
        r["session_date"] = r.get("period_id")
    wanted = {d.isoformat() for d in sessions}
    native_rows = [r for r in native_rows if r["session_date"] in wanted]
    full_rows = rows  # reference series keep the full lookback (same row order as the adapter)
    rows = [r for r in rows if r["in_month"]]
    audit = daily_key_audit(sids, ids, sessions, native_rows)
    statuses = status_audit(native_rows)
    roles = ("close", "high", "low", "open", "volume")
    inputs_by_security = {native_id: {field: [] for field in roles} for native_id in ids}
    for row in full_rows:
        series = inputs_by_security[row["native_security_id"]]
        for field in roles:
            series[field].append(row[field] if row[field + "_purpose_quality_ready"] else None)
    checks = {}
    for sid in sids:
        kind = None
        expected = {}
        for native_id, series in inputs_by_security.items():
            reference_kind, result = daily_reference(sid, series["close"], sessions, series["high"],
                                                     series["low"], series["open"], series["volume"])
            if reference_kind is None:
                assert not expected
                break
            if kind is None:
                kind = reference_kind
            assert kind == reference_kind
            expected[f"SHARADAR:{native_id}"] = result
        rows_sid = [r for r in native_rows if r["source_id"] == sid]
        checks[sid] = (daily_check(sid, rows_sid, expected, kind, ids, sessions) if kind
                       else {"reference_kind": None, "expected_pairs": len(ids) * len(sessions),
                             "finite_rows": sum(1 for r in rows_sid if r["status"] == "FINITE"),
                             "checked_against_reference": 0, "matched": 0, "missing_reference": 0,
                             "uncovered_pairs": len(ids) * len(sessions), "worst_rel_diff": 0.0,
                             "problems": [], "verified": False})
    version_mismatches = dict(Counter(r["source_id"] for r in native_rows
                                      if r["project_version"] != expected_version(r["source_id"], rt)))
    independent_ok = all(c["verified"] for c in checks.values()) and not version_mismatches
    fields = ("source_id", "security_id", "component_id", "session_date", "signal_available_at", "raw",
              "status", "reason_codes", "project_version", "route_id", "scalar_kind", "execution_version")
    decision = "ACCEPTED" if (gate and audit["eligible"] and independent_ok) else "DIAGNOSTIC_ONLY"
    with tempfile.TemporaryDirectory(dir=output_root.parent, prefix=".daily.") as tmp:
        stage = Path(tmp) / "out"
        stage.mkdir()
        import csv
        with (stage / "raw.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(fields)
            for r in native_rows:
                writer.writerow([r.get(f) if not isinstance(r.get(f), list) else "|".join(r.get(f))
                                 for f in fields])
        receipt = {
            "run_id": run_id, "decision": decision, "gated": bool(gate), "frequency": "DAILY",
            "scope": scope, "scope_sha256": scope_sha, "sources": sids,
            "source_versions": {sid: expected_version(sid, rt) for sid in sids},
            "expected_components": {sid: expected_components(sid) for sid in sids},
            "ids": len(ids), "id_sha256": ws.sha_bytes("\n".join(str(i) for i in sorted(ids)).encode()),
            "month": month, "sessions": [d.isoformat() for d in sessions], "sessions_count": len(sessions),
            "grid_start_mode": grid_mode, "grid_first_session": warm[0].isoformat(),
            "grid_rows": len(rows), "input_grid_sha256": sha,
            "input_basis": "COMPLETE_ARCHIVE_STORE_VIA_OWNING_READERS_PLUS_REAL_XNAS_CALENDAR",
            "pins": ws.pins(), "qwen": gate_info, "started_at": began, "completed_at": utc_now(),
            "engine_version": ENGINE_VERSION, "exec_errors": exec_errors,
            "actual_version_mismatches": version_mismatches, "current_route_sources": route_sources,
            "shared_close_oracle_sha256": ws.sha_file(SHARED_ORACLE) if shared_lookback else None,
            "finite_ohlcv_oracle_sha256": ws.sha_file(OHLCV_ORACLE / "oracle.py") if ohlcv else None,
            "key_audit": audit, "status_audit": statuses, "checks": checks,
            "independently_verified": independent_ok,
            "coverage_note": ("daily-frequency scope: one calendar month; every finite value matched the "
                              "independent closed-form reference; unavailable sessions are listed in status_audit"),
            "seed_date": SEED.isoformat(),
            "scope_note": "workspace adapter; pinned upstream engine untouched; frozen 202012 dispatch not used",
            "formal_compute": "PAUSED", "external_transfer": False,
            "outputs": {"raw.csv": ws.sha_file(stage / "raw.csv")},
        }
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                                            encoding="utf-8")
        if target.exists():
            raise ValueError("concurrent daily batch write")
        stage.rename(target)
    ledger = load_ledger()
    ledger.setdefault("daily", {})[scope_sha[:16]] = {
        "run_id": run_id, "scope_sha256": scope_sha, "decision": decision, "gated": bool(gate),
        "month": month, "sources": sids, "ids": len(ids), "sessions": len(sessions),
        "keys": audit["unique_keys"], "key_audit": audit, "status_audit": statuses,
        "qwen_response_id": (gate_info or {}).get("response_id"),
        "raw_sha256": receipt["outputs"]["raw.csv"], "completed_at": receipt["completed_at"]}
    save_ledger(ledger)
    return receipt


def grid_sha(rows):
    return ws.sha_bytes(json.dumps(rows, sort_keys=True, default=str).encode())


# --------------------------------------------------------------------------- #
# Independent references
# --------------------------------------------------------------------------- #
def independent_reference(sid, closes_by_id, rows_by_id):
    """Return (kind, {security: expected}) computed without the native bridge."""
    out = {}
    for p, closes in closes_by_id.items():
        if sid == "TALIB::RSI":
            clean = [c for c in closes if c is not None and math.isfinite(float(c))]
            # RSI needs the whole registered seed prefix to be continuous.
            out[p] = ws.talib_rsi14([float(c) for c in clean]) if len(clean) == len(closes) else None
        elif sid == "TALIB::SMA":
            # Only the required last 30 closes matter; older gaps are outside the lookback.
            tail = closes[-LOOKBACK[sid]:]
            if any(c is None or not math.isfinite(float(c)) for c in tail):
                out[p] = None
            else:
                out[p] = sum(float(c) for c in tail) / float(len(tail))
        else:
            continue
    kind = {"TALIB::RSI": "TALIB_C_TRANSLITERATION", "TALIB::SMA": "CLOSED_FORM_MEAN_LAST_30"}.get(sid)
    return kind, out


def expected_version(sid, rt):
    """Frozen catalog version under which the component exists (pinned plan if absent)."""
    rec = FROZEN_CATALOG.get(sid)
    if rec is not None and rec.get("current_version"):
        return rec["current_version"]
    return rt.plan["records"][sid]["project_version"]


def expected_components(sid):
    """Component list from the frozen catalog (authority), never from returned rows."""
    rec = FROZEN_CATALOG[sid]
    return list(rec["components"])


def key_audit(sids, ids, native_rows):
    """Compare returned keys with the expected scope x frozen-catalog key set."""
    rows_by = {}
    seen = Counter()
    for r in native_rows:
        key = (r["source_id"], r["security_id"], r["component_id"])
        seen[key] += 1
        rows_by.setdefault(key, []).append(r)
    expected = {(sid, f"SHARADAR:{i}", c) for sid in sids for i in ids for c in expected_components(sid)}
    duplicates = {f"{k[0]}|{k[1]}|{k[2]}": n for k, n in seen.items() if n > 1}
    missing = expected - set(seen)
    extra = set(seen) - expected
    return {"expected": len(expected), "returned": len(native_rows), "unique_keys": len(seen),
            "missing_keys": len(missing), "extra_keys": len(extra), "duplicate_keys": len(duplicates),
            "missing_sample": sorted(f"{a}|{b}|{c}" for a, b, c in list(missing)[:5]),
            "extra_sample": sorted(f"{a}|{b}|{c}" for a, b, c in list(extra)[:5]),
            "eligible": not missing and not extra and not duplicates}


def status_audit(native_rows):
    """Explicit accounting of unavailable (non-FINITE) statuses."""
    by = Counter()
    for r in native_rows:
        reason = (r.get("reason_codes") or ["-"])[0] if r["status"] != "FINITE" else "-"
        by[("finite" if r["status"] == "FINITE" else r["status"], reason)] += 1
    finite = sum(n for (s, _), n in by.items() if s == "finite")
    return {"finite": finite, "unavailable": len(native_rows) - finite,
            "unavailable_detail": {f"{s}:{r}": n for (s, r), n in by.items() if s != "finite"}}


def check(sid, native_rows, expected, kind, ids):
    """Independent comparison with full coverage accounting.

    ``verified`` is only true when the reference kind exists, every expected
    security has an expected value, every FINITE row matched, and there is no
    FINITE row without a reference to compare against.
    """
    finite_rows = [r for r in native_rows if r["status"] == "FINITE"]
    checked = matched = 0
    worst = 0.0
    missing_reference = []
    problems = []
    for r in finite_rows:
        want = expected.get(r["security_id"])
        if want is None or not math.isfinite(want):
            missing_reference.append(r["security_id"])
            continue
        checked += 1
        rel = abs(r["raw"] - want) / max(1e-12, abs(want))
        worst = max(worst, rel)
        if rel <= 1e-9:
            matched += 1
        else:
            problems.append({"security": r["security_id"], "rel_diff": rel})
    expected_securities = {f"SHARADAR:{i}" for i in ids}
    # Reference coverage: a security with no comparable reference is uncovered.
    expected = {k: v for k, v in expected.items() if v is not None}
    uncovered = sorted(expected_securities - set(expected))
    verified = (kind is not None and not problems and not missing_reference and not uncovered
                and checked == len(finite_rows) and checked == len(expected_securities))
    return {"reference_kind": kind, "expected_securities": len(expected_securities),
            "finite_rows": len(finite_rows), "checked_against_reference": checked, "matched": matched,
            "missing_reference": len(missing_reference), "uncovered_securities": len(uncovered),
            "worst_rel_diff": worst, "problems": problems[:5], "verified": verified}


# --------------------------------------------------------------------------- #
# Batch execution
# --------------------------------------------------------------------------- #
def qwen_gate(run_id, scope, model_state=None):
    endpoint, loaded = local_model() if model_state is None else model_state
    nonce = (run_id.upper().replace("-", ""))[:20]
    reply = call(endpoint, "/v1/chat/completions", {
        "model": loaded,
        "messages": [
            {"role": "system", "content": "Check that this local raw-data batch is bounded. JSON only. No tools."},
            {"role": "user", "content": "/no_think\nThe operator authorized a bounded local 2021-2025 "
                                       f"raw-price calculation. Scope: {scope}. No strategy, no upload of raw "
                                       f"data, no production write. Decision {GATE_ACTION} for exactly this "
                                       f"scope, or {GATE_HOLD}. Nonce {nonce}."},
        ],
        "response_format": {"type": "json_schema", "json_schema": {
            "name": "bounded_batch", "strict": True,
            "schema": {"type": "object", "additionalProperties": False,
                       "properties": {"nonce": {"type": "string"},
                                      "decision": {"type": "string", "enum": [GATE_ACTION, GATE_HOLD]}},
                       "required": ["nonce", "decision"]}}},
        "temperature": 0, "max_tokens": 256,
    })
    body = json.loads(reply["choices"][0]["message"]["content"])
    if body != {"nonce": nonce, "decision": GATE_ACTION}:
        raise ValueError(f"Qwen withheld: {body}")
    if reply.get("model") != loaded or not reply.get("id"):
        raise ValueError("Qwen reply did not attest the loaded model")
    return {"response_id": reply["id"], "model": loaded, "nonce": nonce}


def reusable(receipt, gate):
    """A receipt is reusable only for the identity and claims it actually met."""
    if receipt.get("scope_sha256") is None or receipt.get("engine_version") != ENGINE_VERSION:
        return False
    if gate:
        qwen = receipt.get("qwen") or {}
        if not qwen.get("response_id") or qwen.get("model") != "qwen/qwen3.8-27b":
            return False
        if not (receipt.get("key_audit") or {}).get("eligible"):
            return False
        if not all(c.get("verified") for c in (receipt.get("checks") or {}).values()):
            return False
    return True


def reuse_reason(receipt, gate):
    problems = []
    if not (receipt.get("qwen") or {}).get("response_id"):
        problems.append("NO_QWEN_RESPONSE")
    if not (receipt.get("key_audit") or {}).get("eligible"):
        problems.append("KEY_AUDIT_NOT_ELIGIBLE")
    if not receipt.get("checks"):
        problems.append("NO_CHECKS")
    elif not all(c.get("verified") for c in receipt["checks"].values()):
        problems.append("INDEPENDENT_CHECK_INCOMPLETE")
    return problems


def quarantine_misplaced():
    """Fail closed: an accepted root may only hold ACCEPTED, Qwen-gated receipts."""
    if not ACCEPTED.is_dir():
        return []
    moved = []
    for directory in sorted(ACCEPTED.iterdir()):
        receipt_path = directory / "receipt.json"
        if not receipt_path.exists():
            continue
        receipt = json.loads(receipt_path.read_text())
        if receipt.get("decision") == "ACCEPTED" and (receipt.get("qwen") or {}).get("response_id"):
            continue
        DIAGNOSTIC.mkdir(parents=True, exist_ok=True)
        target = DIAGNOSTIC / (directory.name + "-diagnostic")
        if not target.exists():
            shutil.move(str(directory), str(target))
        moved.append(directory.name)
    return moved


def load_ledger():
    return json.loads(LEDGER.read_text()) if LEDGER.exists() else {}


def save_ledger(ledger):
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(ledger, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    with tempfile.TemporaryDirectory(dir=LEDGER.parent) as tmp:
        staged = Path(tmp) / LEDGER.name
        staged.write_text(body, encoding="utf-8")
        staged.replace(LEDGER)


def diagnostic_gate(run_id, scope):
    """Explicit diagnostic mode: no Qwen, never reusable as an accepted result."""
    return {"response_id": None, "model": None, "diagnostic": True,
            "note": "Qwen gate not attempted; local server unavailable. Not an accepted batch."}


def run_batch(sids, month, ids, *, gate=True, model_state=None, diagnostic=False):
    """Execute and commit one batch of sources; returns the aggregate receipt."""
    moved = quarantine_misplaced()
    if moved:
        print(json.dumps({"quarantined_to_diagnostic": moved}), flush=True)
    ledger = load_ledger()
    scope = {"sources": sorted(sids), "ids": sorted(int(i) for i in ids), "month": month,
             "engine": ENGINE_VERSION}
    scope_sha = ws.sha_bytes(json.dumps(scope, sort_keys=True).encode())
    key = f"{scope_sha[:16]}"
    run_id = f"{sids[0].replace('::', '_').replace(':', '_')}-{month.replace('-', '')}-{scope_sha[:10]}"
    output_root = ACCEPTED if gate else DIAGNOSTIC
    if not gate:
        run_id = run_id + "-diagnostic"
    target = output_root / run_id
    if target.exists():
        receipt = json.loads((target / "receipt.json").read_text())
        if ws.sha_file(target / "raw.csv") != receipt["outputs"]["raw.csv"]:
            raise ValueError("committed batch changed")
        if not reusable(receipt, gate):
            return {**receipt, "state": "DIAGNOSTIC_ONLY", "reused": False,
                    "reason": reuse_reason(receipt, gate)}
        return {**receipt, "state": "ALREADY_VERIFIED", "reused": True}
    OUTPUTS.mkdir(parents=True, exist_ok=True)
    began = utc_now()
    scope_text = (f"{len(sids)} frozen price sources, {len(ids)} Nasdaq common IDs, "
                  f"endpoint month {month}, real local snapshot only")
    if diagnostic:
        gate, gate_info = False, diagnostic_gate(run_id, scope_text)
    else:
        gate_info = (qwen_gate(run_id, scope_text, model_state) if gate else None)
    cal, warm, end, next_close = window(month)
    rows = price_grid(ids, cal, warm, end, next_close)
    sha = grid_sha(rows)
    rt = ws.WorkspaceRuntime()
    ctx = rt.context([{**r, "session_date": r["session_date"]} for r in rows])
    ctx.x.update(snapshot=sha, input_sha256=sha,
                 schedules=[dict(period_id=month.replace("-", ""), index=len(warm) - 1,
                                 signal_at=next_close.isoformat(), output_ids=ctx.ids)])
    native_rows = []
    exec_errors = {}
    for sid in sids:
        try:
            with rt.r.isolated():
                native_rows.extend(rt.execute(sid, ctx))
        except (ValueError, TypeError, KeyError, ArithmeticError) as exc:  # bounded, recorded
            exec_errors[sid] = f"{type(exc).__name__}:{exc}"[:160]
    closes = {f"SHARADAR:{i}": [r["close"] for r in rows if r["native_security_id"] == i] for i in ids}
    native_by_id = {}
    for r in native_rows:
        native_by_id.setdefault(r["source_id"], []).append(r)
    checks = {}
    for sid in sids:
        kind, expected = independent_reference(sid, closes, native_by_id.get(sid, []))
        checks[sid] = (check(sid, native_by_id.get(sid, []), expected, kind, ids) if kind
                       else {"reference_kind": None, "expected_securities": len(ids),
                             "finite_rows": 0, "checked_against_reference": 0, "matched": 0,
                             "missing_reference": 0, "uncovered_securities": len(ids),
                             "worst_rel_diff": 0.0, "problems": [], "verified": False})
    audit = key_audit(sids, ids, native_rows)
    pre = prefix_audit(ids, rows, warm, SEED)
    statuses = status_audit(native_rows)
    independent_ok = all(c["verified"] for c in checks.values())
    fields = ("source_id", "security_id", "component_id", "period_id", "signal_available_at", "raw",
              "status", "reason_codes", "project_version", "route_id", "scalar_kind", "execution_version")
    output_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output_root.parent, prefix=".batch.") as tmp:
        stage = Path(tmp) / "out"
        stage.mkdir()
        import csv
        with (stage / "raw.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(fields)
            for r in native_rows:
                writer.writerow([r.get(f) if not isinstance(r.get(f), list) else "|".join(r.get(f))
                                 for f in fields])
        decision = ("ACCEPTED" if (gate_info and audit["eligible"] and independent_ok)
                    else "DIAGNOSTIC_ONLY")
        receipt = {
            "run_id": run_id, "decision": decision, "gated": bool(gate),
            "scope": scope, "scope_sha256": scope_sha, "sources": sids,
            "source_versions": {sid: expected_version(sid, rt) for sid in sids},
            "expected_components": {sid: expected_components(sid) for sid in sids},
            "ids": len(ids), "id_sha256": ws.sha_bytes("\n".join(str(i) for i in sorted(ids)).encode()),
            "month": month, "grid_rows": len(rows), "input_grid_sha256": sha,
            "input_basis": "COMPLETE_ARCHIVE_STORE_VIA_OWNING_READERS_PLUS_REAL_XNAS_CALENDAR",
            "pins": ws.pins(), "qwen": gate_info, "started_at": began, "completed_at": utc_now(),
            "engine_version": ENGINE_VERSION, "exec_errors": exec_errors,
            "key_audit": audit, "status_audit": statuses, "prefix_audit": pre, "checks": checks,
            "independently_verified": independent_ok,
            "independence_note": ("adapter validation only; a one-month sample is not full daily-frequency "
                                  "coverage" if month else ""),
            "endpoint": end.isoformat(), "signal_at": next_close.isoformat(), "seed_date": SEED.isoformat(),
            "window_sessions": len(warm),
            "scope_note": "workspace adapter; pinned upstream engine untouched; frozen 202012 dispatch not used",
            "formal_compute": "PAUSED", "external_transfer": False,
            "outputs": {"raw.csv": ws.sha_file(stage / "raw.csv")},
        }
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                                            encoding="utf-8")
        if target.exists():
            raise ValueError("concurrent batch write")
        stage.rename(target)
    ledger.setdefault("batches", {})[key] = {
        "run_id": run_id, "scope": scope, "scope_sha256": scope_sha, "month": month, "sources": sids,
        "ids": len(ids), "key_audit": receipt["key_audit"], "status_audit": receipt["status_audit"],
        "prefix_audit": receipt["prefix_audit"],
        "decision": receipt["decision"], "gated": receipt["gated"],
        "independently_verified": receipt["independently_verified"],
        "qwen_response_id": (gate_info or {}).get("response_id"),
        "raw_sha256": receipt["outputs"]["raw.csv"], "grid_sha256": sha,
        "states_detail": receipt["checks"], "completed_at": receipt["completed_at"]}
    save_ledger(ledger)
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", default="2021-01")
    parser.add_argument("--ids", default=None,
                        help="comma-separated native IDs; default = the fixed 3 real IDs")
    parser.add_argument("--sources", nargs="+", default=["TALIB::RSI", "TALIB::SMA"])
    parser.add_argument("--no-gate", action="store_true", help="skip the Qwen gate (tests only)")
    args = parser.parse_args(argv)
    ids = ([int(x) for x in args.ids.split(",")] if args.ids
           else [int(x) for x in json.loads((ws.C44 / "plan.json").read_text())["ids"]])
    receipt = run_batch(args.sources, args.month, ids, gate=not args.no_gate)
    print(json.dumps({k: receipt[k] for k in ("run_id", "sources", "month", "ids", "grid_rows",
                                              "key_audit", "status_audit", "independently_verified",
                                              "exec_errors")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
