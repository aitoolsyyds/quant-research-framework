"""Independent daily price references using the current frozen parameters."""

import math


ENDPOINT_SOURCES = frozenset((
    "TALIB::MOM", "TALIB::ROC", "TALIB::ROCP", "TALIB::ROCR", "TALIB::ROCR100",
))
WINDOW_PERIODS = {"TALIB::AVGDEV": 14, "TALIB::WMA": 30}
SOURCES = tuple(sorted(ENDPOINT_SOURCES | WINDOW_PERIODS.keys() | {"TALIB::MEDPRICE"}))


def endpoint_value(sid, previous, close):
    if previous is None or close is None or previous <= 0 or close <= 0:
        return None
    if sid == "TALIB::MOM":
        return close - previous
    if sid == "TALIB::ROCP":
        return (close - previous) / previous
    ratio = close / previous
    if sid == "TALIB::ROC":
        return 100.0 * (ratio - 1.0)
    return 100.0 * ratio if sid == "TALIB::ROCR100" else ratio


def window_value(sid, values):
    if len(values) != WINDOW_PERIODS[sid] or any(v is None or v <= 0 for v in values):
        return None
    if sid == "TALIB::WMA":
        weights = range(1, len(values) + 1)
        return math.fsum(w * v for w, v in zip(weights, values, strict=True)) / sum(weights)
    mean = math.fsum(values) / len(values)
    return math.fsum(abs(v - mean) for v in values) / len(values)


def reference(sid, closes, sessions, highs, lows):
    offset = len(closes) - len(sessions)
    result = {}
    for index, session in enumerate(sessions, offset):
        if sid == "TALIB::MEDPRICE":
            high, low = highs[index], lows[index]
            value = None if high is None or low is None else (high + low) / 2.0
        elif sid in ENDPOINT_SOURCES:
            value = endpoint_value(sid, closes[index - 10], closes[index]) if index >= 10 else None
        else:
            first = max(0, index + 1 - WINDOW_PERIODS[sid])
            value = window_value(sid, closes[first:index + 1])
        result[session.isoformat()] = value
    return "FROZEN_CLOSED_FORM_" + sid.split("::")[1], result
