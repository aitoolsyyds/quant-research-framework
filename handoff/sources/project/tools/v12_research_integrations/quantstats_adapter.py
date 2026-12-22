"""Recompute statistics from the published 04 net return series only."""

from decimal import Decimal
from math import isfinite

import pandas as pd
from quantstats import stats

from domains.historical_performance.workspace_snapshot import SOURCE_BINDING, select_historical_workspace


def replay(_project, params):
    workspace = select_historical_workspace(params.get("as_of")).get("workspace")
    if workspace is None:
        raise ValueError("NATIVE_REPORT_NOT_YET_AVAILABLE")
    performance = workspace["performance"]
    initial, *periods = performance["valuations"]
    if (performance["return_basis"] != "net_total_return"
            or initial["period_net_return_pct"] is not None
            or not periods):
        raise ValueError("NATIVE_NET_RETURN_SERIES_UNAVAILABLE")
    stamps = pd.DatetimeIndex([row["at"] for row in [initial, *periods]])
    if stamps.tz is None or not stamps.is_monotonic_increasing or not stamps.is_unique:
        raise ValueError("NATIVE_NET_RETURN_TIMESTAMPS_INVALID")
    values = [Decimal(row["period_net_return_pct"]) / 100 for row in periods]
    if any(not value.is_finite() or value <= -1 for value in values):
        raise ValueError("NATIVE_NET_RETURN_INVALID")
    returns = pd.Series([float(value) for value in values], index=stamps[1:], dtype=float)
    indexed = pd.Series([1.0, *(1.0 + returns).cumprod()], index=stamps, dtype=float)
    compounded = float(stats.comp(returns)) * 100
    drawdown = abs(float(stats.max_drawdown(indexed))) * 100
    if not isfinite(compounded) or not isfinite(drawdown):
        raise ValueError("QUANTSTATS_METRIC_UNAVAILABLE")
    if (abs(Decimal(str(compounded)) - Decimal(performance["net_return_pct"])) > Decimal("0.000001")
            or abs(Decimal(str(drawdown)) - Decimal(performance["max_drawdown_pct"])) > Decimal("0.000001")):
        raise ValueError("QUANTSTATS_SOURCE_RECONCILIATION_FAILED")
    return {
        **{key: workspace[key] for key in SOURCE_BINDING},
        "period_net_returns": [{key: row[key] for key in ("at", "period_net_return_pct")} for row in periods],
        "observations": len(periods),
        "compounded_return_pct": format(compounded, ".8f"),
        "max_drawdown_magnitude_pct": format(drawdown, ".8f"),
        "return_basis": performance["return_basis"],
        "sample_frequency": "published_intervals",
    }
