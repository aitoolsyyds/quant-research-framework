"""pilot_core.py - core math for the Nasdaq monthly-selection pilot.

Stdlib only, Python 3.11+. No I/O and no side effects at import.

Conventions
-----------
* Every public factor returns a `Value` (FINITE / NULL / HELD).
* NULL means known missing or insufficient history: the name does not qualify.
* HELD means unknown, late, malformed or unprovable: the name is withheld.
* Reasons are short, stable, upper-case codes.
* Aggregates over several inputs report HELD before NULL. The sequential
  technical walk reports whichever terminal event comes first, because a known
  null permanently invalidates the seed prefix.
"""
from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from datetime import date, datetime

__all__ = [
    "Value",
    "FINITE",
    "NULL",
    "HELD",
    "TECHNICAL_SEED",
    "SCORED_KEYS",
    "read_value",
    "liquidity_rank",
    "momentum",
    "high52",
    "technical",
    "financial",
    "percentile",
    "score_features",
]

FINITE = "FINITE"
NULL = "NULL"
HELD = "HELD"
_STATES = (FINITE, NULL, HELD)

TECHNICAL_SEED = date(2018, 1, 2)  # fixed warm-up seed callers are expected to pass
SCORED_KEYS = ("mom12_1", "high52", "gross_assets", "ocf_assets")

_LIQUIDITY_WINDOW = 60
_RSI_PERIOD = 14
_NATR_PERIOD = 14
_PRICE_FIELDS = frozenset({"split_close", "split_high", "split_low", "return_index"})
_VOLUME_FIELDS = frozenset({"dollar_volume"})
_CARRIER_MIN_MONTHS = 4
_CARRIER_MAX_MONTHS = 18


# --------------------------------------------------------------------------- #
# Value and small helpers
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Value:
    raw: float | None
    state: str
    reason: str

    def __post_init__(self) -> None:
        if self.state not in _STATES:
            raise ValueError(f"invalid state: {self.state!r}")
        if self.state == FINITE:
            if self.raw is None or not _is_finite_number(self.raw):
                raise ValueError("FINITE requires a finite raw value")
        elif self.raw is not None:
            raise ValueError("non-FINITE state requires raw=None")


def _is_finite_number(x: object) -> bool:
    return (
        isinstance(x, (int, float))
        and not isinstance(x, bool)
        and math.isfinite(x)
    )


def _fin(x: float, reason: str = "OK") -> Value:
    return Value(float(x), FINITE, reason)


def _null(reason: str) -> Value:
    return Value(None, NULL, reason)


def _held(reason: str) -> Value:
    return Value(None, HELD, reason)


def _guard(x: float) -> Value:
    """FINITE if x is a finite float, else HELD."""
    return _fin(x) if math.isfinite(x) else _held("NONFINITE_RESULT")


def _aware(dt: object) -> bool:
    return (
        isinstance(dt, datetime)
        and dt.tzinfo is not None
        and dt.utcoffset() is not None
    )


def _month_index(d: date) -> int:
    return d.year * 12 + d.month - 1


def _strictly_increasing(items: list) -> bool:
    return all(a < b for a, b in zip(items, items[1:]))


def _first_state(values: list[Value], state: str) -> Value | None:
    for v in values:
        if v.state == state:
            return v
    return None


def _aggregate_blockers(values: list[Value]) -> Value | None:
    """HELD before NULL; None when every value is FINITE."""
    return _first_state(values, HELD) or _first_state(values, NULL)


# --------------------------------------------------------------------------- #
# Market inputs
# --------------------------------------------------------------------------- #
def read_value(row: dict | None, field: str, cutoff: datetime) -> Value:
    """Read one market field as known at `cutoff`."""
    if row is None:
        return _held("NO_INPUT_ROW")
    if field not in _PRICE_FIELDS and field not in _VOLUME_FIELDS:
        return _held("UNKNOWN_FIELD")

    status = row.get("status")
    if status == "UNKNOWN":
        return _held("STATUS_UNKNOWN")  # held even if a value is supplied
    available_at = row.get("available_at")
    if not _aware(available_at):
        return _held("MALFORMED_CLOCK")
    if available_at > cutoff:
        return _held("LATE_INPUT")
    if status == "KNOWN_NULL":
        return _null("KNOWN_NULL")
    if status != "VALID":
        return _held("MALFORMED_STATUS")

    if field not in row:
        return _held("MISSING_FIELD")
    raw = row[field]
    if raw is None:
        return _null("FIELD_NULL")
    if not _is_finite_number(raw):
        return _held("INVALID_VALUE")
    if field in _PRICE_FIELDS and raw <= 0:
        return _held("INVALID_VALUE")
    if field in _VOLUME_FIELDS and raw < 0:
        return _held("INVALID_VALUE")
    return _fin(raw)


def liquidity_rank(
    market: dict[date, dict], sessions: list[date], cutoff: datetime
) -> Value:
    """Median dollar volume over exactly the last 60 sessions."""
    if len(sessions) < _LIQUIDITY_WINDOW:
        return _null("INSUFFICIENT_SESSIONS")
    if not _strictly_increasing(sessions):
        return _held("MALFORMED_SESSIONS")

    window = sessions[-_LIQUIDITY_WINDOW:]
    values = [read_value(market.get(s), "dollar_volume", cutoff) for s in window]
    blocker = _aggregate_blockers(values)
    if blocker is not None:
        return blocker
    return _guard(statistics.median(v.raw for v in values))


def momentum(
    market: dict[date, dict], sessions: list[date], asof: date, cutoff: datetime
) -> Value:
    """12-1 momentum: index(t-1 month end) / index(t-12 month end) - 1."""
    if not _strictly_increasing(sessions):
        return _held("MALFORMED_SESSIONS")

    current = _month_index(asof)
    history = [s for s in sessions if s <= asof and _month_index(s) < current]
    if not history:
        return _null("INSUFFICIENT_HISTORY")

    start_month = current - 12
    if _month_index(history[0]) > start_month:
        return _null("INSUFFICIENT_HISTORY")

    month_end: dict[int, date] = {}
    for s in history:  # chronological: last write per calendar month wins
        month_end[_month_index(s)] = s

    endpoints: list[date] = []
    for m in range(start_month, current):
        if m not in month_end:
            return _held("UNCOVERED_MONTH")
        endpoints.append(month_end[m])

    values = [read_value(market.get(s), "return_index", cutoff) for s in endpoints]
    blocker = _aggregate_blockers(values)
    if blocker is not None:
        return blocker
    return _guard(values[-1].raw / values[0].raw - 1.0)


def high52(
    market: dict[date, dict], sessions: list[date], asof: date, cutoff: datetime
) -> Value:
    """Last valid close this month / max valid close over the 12-month window."""
    if not _strictly_increasing(sessions):
        return _held("MALFORMED_SESSIONS")
    explicit = [d for d, r in market.items() if r is not None]
    if not explicit:
        return _held("NO_INPUT_ROW")
    earliest = min(explicit)

    current = _month_index(asof)
    first_month = current - 11
    window = [s for s in sessions if s <= asof and _month_index(s) >= first_month]

    closes: list[float] = []
    last_current: float | None = None
    held: Value | None = None
    for s in window:
        if s < earliest:
            continue  # pre-coverage (IPO): caller verifies eligibility
        v = read_value(market.get(s), "split_close", cutoff)
        if v.state == HELD:
            if held is None:
                held = v
            continue
        if v.state == NULL:
            continue  # explicit known missing is ignored
        closes.append(v.raw)
        if _month_index(s) == current:
            last_current = v.raw

    if held is not None:
        return held
    if not closes or last_current is None:
        return _null("NO_VALID_OBSERVATION")
    return _guard(last_current / max(closes))


# --------------------------------------------------------------------------- #
# Technical indicators
# --------------------------------------------------------------------------- #
def _walk(market, seq, cutoff, reader):
    """Read rows in order; stop at the first non-finite event (no restart)."""
    out = []
    for s in seq:
        terminal, payload = reader(market.get(s), cutoff)
        if terminal is not None:
            return None, terminal
        out.append(payload)
    return out, None


def _read_close(row, cutoff):
    v = read_value(row, "split_close", cutoff)
    if v.state != FINITE:
        return v, None
    return None, v.raw


def _read_hlc(row, cutoff):
    values = [
        read_value(row, f, cutoff) for f in ("split_high", "split_low", "split_close")
    ]
    blocker = _aggregate_blockers(values)
    if blocker is not None:
        return blocker, None
    high, low, close = (v.raw for v in values)
    if high < low:
        return _held("INVALID_HIGH_LOW"), None
    return None, (high, low, close)


def _rsi(closes: list[float]) -> Value:
    p = _RSI_PERIOD
    if len(closes) <= p:
        return _null("INSUFFICIENT_HISTORY")
    changes = [b - a for a, b in zip(closes, closes[1:])]
    gains = [c if c > 0 else 0.0 for c in changes]
    losses = [-c if c < 0 else 0.0 for c in changes]
    avg_gain = sum(gains[:p]) / p
    avg_loss = sum(losses[:p]) / p
    for g, l in zip(gains[p:], losses[p:]):
        avg_gain = (avg_gain * (p - 1) + g) / p
        avg_loss = (avg_loss * (p - 1) + l) / p
    if avg_gain == 0 and avg_loss == 0:
        return _fin(50.0)
    if avg_loss == 0:
        return _fin(100.0)
    if avg_gain == 0:
        return _fin(0.0)
    return _guard(100.0 * avg_gain / (avg_gain + avg_loss))


def _natr(bars: list[tuple[float, float, float]]) -> Value:
    p = _NATR_PERIOD
    true_ranges = []
    for (_, _, prev_close), (high, low, _) in zip(bars, bars[1:]):
        true_ranges.append(
            max(high - low, abs(high - prev_close), abs(low - prev_close))
        )
    if len(true_ranges) < p:
        return _null("INSUFFICIENT_HISTORY")
    atr = sum(true_ranges[:p]) / p
    for tr in true_ranges[p:]:
        atr = (atr * (p - 1) + tr) / p
    return _guard(100.0 * atr / bars[-1][2])


def technical(
    market: dict[date, dict],
    sessions: list[date],
    asof: date,
    cutoff: datetime,
    seed: date,
) -> tuple[Value, Value]:
    """(RSI14, NATR14) with Wilder smoothing over the continuous seed prefix."""
    if not _strictly_increasing(sessions):
        v = _held("MALFORMED_SESSIONS")
        return v, v
    explicit = [d for d, r in market.items() if r is not None]
    if not explicit:
        v = _held("NO_INPUT_ROW")
        return v, v

    start = max(seed, min(explicit))
    seq = [s for s in sessions if start <= s <= asof]
    if not seq:
        v = _null("NO_SESSIONS")
        return v, v

    closes, terminal = _walk(market, seq, cutoff, _read_close)
    rsi = terminal if terminal is not None else _rsi(closes)

    bars, terminal = _walk(market, seq, cutoff, _read_hlc)
    natr = terminal if terminal is not None else _natr(bars)
    return rsi, natr


# --------------------------------------------------------------------------- #
# Financial factors
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class _Sel:
    report: dict
    period_end: date
    conflict: bool


_FINGERPRINT_FIELDS = (
    "period_end", "status", "assets", "gross_profit", "revenue", "cost", "ocf",
)


def _fingerprint(report: dict) -> tuple:
    return tuple(report.get(k) for k in _FINGERPRINT_FIELDS)


def _select_reports(reports: list[dict], cutoff: datetime) -> dict[tuple, _Sel]:
    """Latest physical report per (dimension, fiscal year, quarter) known at cutoff.

    Selection ignores status: a newer UNKNOWN revision supersedes an older
    VALID one. Same-timestamp duplicates with different content are flagged.
    """
    best: dict[tuple, tuple[datetime, list[dict]]] = {}
    for r in reports:
        dim = r.get("dimension")
        if dim not in ("ARY", "ARQ"):
            continue
        at = r.get("available_at")
        if not _aware(at) or at > cutoff:
            continue  # future or unplaceable in time: not known at cutoff
        if not isinstance(r.get("period_end"), date):
            continue
        quarter = r.get("fiscal_quarter") if dim == "ARQ" else 0
        key = (dim, r.get("fiscal_year"), quarter)
        cur = best.get(key)
        if cur is None or at > cur[0]:
            best[key] = (at, [r])
        elif at == cur[0]:
            cur[1].append(r)

    selected: dict[tuple, _Sel] = {}
    for key, (_, group) in best.items():
        first = _fingerprint(group[0])
        conflict = any(_fingerprint(g) != first for g in group[1:])
        period_end = max(g["period_end"] for g in group)
        selected[key] = _Sel(group[0], period_end, conflict)
    return selected


def _carrier(selected: dict[tuple, _Sel], dim: str, asof: date) -> _Sel | None:
    """Latest period in the 4-18 calendar-month window for one dimension."""
    now = _month_index(asof)
    eligible = [
        s
        for key, s in selected.items()
        if key[0] == dim
        and _CARRIER_MIN_MONTHS <= now - _month_index(s.period_end) <= _CARRIER_MAX_MONTHS
    ]
    if not eligible:
        return None
    top = max(s.period_end for s in eligible)
    tops = [s for s in eligible if s.period_end == top]
    if len(tops) > 1:  # two distinct reports claim the same latest period
        return _Sel(tops[0].report, top, True)
    return tops[0]


def _gate(sel: _Sel) -> Value | None:
    if sel.conflict:
        return _held("CONFLICTING_DUPLICATE")
    status = sel.report.get("status")
    if status == "UNKNOWN":
        return _held("STATUS_UNKNOWN")
    if status == "KNOWN_NULL":
        return _null("KNOWN_NULL")
    if status != "VALID":
        return _held("MALFORMED_STATUS")
    return None


def _num(report: dict, name: str) -> Value:
    x = report.get(name)
    if x is None:
        return _null("FIELD_NULL")
    if not _is_finite_number(x):
        return _held("INVALID_VALUE")
    return _fin(x)


def _assets(report: dict) -> Value:
    v = _num(report, "assets")
    if v.state == FINITE:
        if v.raw < 0:
            return _held("NEGATIVE_ASSETS")  # vendor fallback unknown
        if v.raw == 0:
            return _held("ZERO_ASSETS")
    return v


def _rev_minus_cost(report: dict) -> Value:
    revenue, cost = _num(report, "revenue"), _num(report, "cost")
    blocker = _aggregate_blockers([revenue, cost])
    if blocker is not None:
        return blocker
    return _guard(revenue.raw - cost.raw)


def _numerator(report: dict, factor: str, annual: bool) -> Value:
    if factor == "OCF":
        return _num(report, "ocf")
    if annual:
        gross = _num(report, "gross_profit")
        if gross.state != NULL:
            return gross
    return _rev_minus_cost(report)  # annual fallback, or quarterly (raw GP ignored)


def _ratio(numerator: Value, assets: Value) -> Value:
    blocker = _aggregate_blockers([numerator, assets])
    if blocker is not None:
        return blocker
    return _guard(numerator.raw / assets.raw)


def _annual_branch(sel: _Sel, factor: str) -> Value:
    gate = _gate(sel)
    if gate is not None:
        return gate
    return _ratio(_numerator(sel.report, factor, True), _assets(sel.report))


def _quarter_chain(selected: dict[tuple, _Sel], carrier: _Sel):
    report = carrier.report
    fy, fq = report.get("fiscal_year"), report.get("fiscal_quarter")
    if (
        isinstance(fy, bool) or isinstance(fq, bool)
        or not isinstance(fy, int) or not isinstance(fq, int)
        or not 1 <= fq <= 4
    ):
        return None, _held("MALFORMED_QUARTER")
    index = fy * 4 + (fq - 1)
    chain: list[_Sel] = []
    for back in (3, 2, 1):
        j = index - back
        sel = selected.get(("ARQ", j // 4, j % 4 + 1))
        if sel is None:
            return None, _held("INCOMPLETE_QUARTERS")
        chain.append(sel)
    chain.append(carrier)
    ends = [s.period_end for s in chain]
    if not _strictly_increasing(ends):
        return None, _held("QUARTER_ORDER_MISMATCH")
    return chain, None


def _quarterly_branch(selected: dict[tuple, _Sel], carrier: _Sel, factor: str) -> Value:
    gate = _gate(carrier)
    if gate is not None:
        return gate
    chain, problem = _quarter_chain(selected, carrier)
    if problem is not None:
        return problem

    parts: list[Value] = []
    for sel in chain:
        g = _gate(sel)
        parts.append(g if g is not None else _numerator(sel.report, factor, False))
    blocker = _aggregate_blockers(parts)
    if blocker is not None:
        return blocker
    total = _guard(math.fsum(p.raw for p in parts))
    return _ratio(total, _assets(carrier.report))


def _financial_factor(selected: dict[tuple, _Sel], asof: date, factor: str) -> Value:
    candidates: list[tuple[int, int, Value]] = []
    for rank, dim in enumerate(("ARY", "ARQ")):  # annual wins ties
        carrier = _carrier(selected, dim, asof)
        if carrier is None:
            continue
        if dim == "ARY":
            value = _annual_branch(carrier, factor)
        else:
            value = _quarterly_branch(selected, carrier, factor)
        candidates.append((-carrier.period_end.toordinal(), rank, value))
    candidates.sort(key=lambda t: (t[0], t[1]))

    first_null: Value | None = None
    for _, _, value in candidates:
        if value.state in (FINITE, HELD):  # HELD blocks older / less-preferred
            return value
        if first_null is None:
            first_null = value  # known null may fall back to the other dimension
    return first_null if first_null is not None else _null("NO_ELIGIBLE_REPORT")


def financial(
    reports: list[dict], asof: date, cutoff: datetime
) -> tuple[Value, Value]:
    """(gross profit / assets, operating cash flow / assets)."""
    selected = _select_reports(reports, cutoff)
    return (
        _financial_factor(selected, asof, "GROSS"),
        _financial_factor(selected, asof, "OCF"),
    )


# --------------------------------------------------------------------------- #
# Cross-sectional scoring
# --------------------------------------------------------------------------- #
def percentile(values: dict[str, float]) -> dict[str, float]:
    """Mean-rank percentile in [0, 100]; ties share the mean rank; singleton is 50."""
    n = len(values)
    if n == 0:
        return {}
    for key, v in values.items():
        if not _is_finite_number(v):
            raise ValueError(f"non-finite value for {key!r}")
    if n == 1:
        return {next(iter(values)): 50.0}

    ordered = sorted(values.items(), key=lambda kv: (kv[1], kv[0]))
    out: dict[str, float] = {}
    i = 0
    while i < n:
        j = i
        while j + 1 < n and ordered[j + 1][1] == ordered[i][1]:
            j += 1
        pct = 100.0 * ((i + j) / 2.0) / (n - 1)
        for t in range(i, j + 1):
            out[ordered[t][0]] = pct
        i = j + 1
    return {k: out[k] for k in sorted(out)}


def score_features(
    rows: dict[str, dict[str, Value]], weights: dict[str, float]
) -> dict[str, dict]:
    """Weighted percentile score over the complete-case cohort.

    Only the four keys in SCORED_KEYS are scored; RSI/NATR stay diagnostic.
    """
    for key in SCORED_KEYS:
        if key not in weights or not _is_finite_number(weights[key]):
            raise ValueError(f"missing or non-finite weight for {key!r}")

    cohort: dict[str, dict[str, float]] = {}
    excluded: dict[str, str] = {}
    for sid in sorted(rows):
        features = rows[sid]
        vals: dict[str, float] = {}
        held = False
        null = False
        for key in SCORED_KEYS:
            v = features.get(key)
            if not isinstance(v, Value):
                held = True
            elif v.state == FINITE and _is_finite_number(v.raw):
                vals[key] = float(v.raw)
            elif v.state == NULL:
                null = True
            else:
                held = True
        if held:
            excluded[sid] = HELD
        elif null:
            excluded[sid] = NULL
        else:
            cohort[sid] = vals

    pct_by_key = {
        key: percentile({sid: cohort[sid][key] for sid in cohort})
        for key in SCORED_KEYS
    }

    scored: dict[str, tuple[float, dict[str, float]]] = {}
    for sid in cohort:
        contributions = {
            key: float(weights[key]) * pct_by_key[key][sid] for key in SCORED_KEYS
        }
        scored[sid] = (math.fsum(contributions.values()), contributions)

    ranking = sorted(scored, key=lambda sid: (-scored[sid][0], sid))
    rank_of = {sid: i + 1 for i, sid in enumerate(ranking)}

    result: dict[str, dict] = {}
    for sid in sorted(rows):
        if sid in scored:
            score, contributions = scored[sid]
            result[sid] = {
                "score": score,
                "rank": rank_of[sid],
                "contributions": contributions,
                "state": FINITE,
            }
        else:
            result[sid] = {
                "score": None,
                "rank": None,
                "contributions": {},
                "state": excluded[sid],
            }
    return result
