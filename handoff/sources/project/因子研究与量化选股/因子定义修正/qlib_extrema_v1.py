"""Current Qlib extrema definitions with the documented complete-window rule."""
from math import isfinite

VERSION = 'QLIB_ARGEXTREMA_COMPLETE_VALID_WINDOW_v1'
FIELDS = {
    'QLIB::IMAX': ('high',),
    'QLIB::IMIN': ('low',),
    'QLIB::IMXD': ('high', 'low'),
}
WINDOW = 5


def calculate(source_id, context):
    """Use the existing point-in-time context for each required dated price."""
    fields = FIELDS[source_id]
    last = context.q['index']
    if last + 1 < WINDOW:
        return None, 'HELD_ARGEXTREMA_INSUFFICIENT_HISTORY'
    observations = {
        field: [context.get(field, index) for index in range(last - WINDOW + 1, last + 1)]
        for field in fields
    }
    if any(value is None or not isfinite(value) or value <= 0 for series in observations.values() for value in series):
        return None, 'HELD_ARGEXTREMA_INCOMPLETE_VALID_WINDOW'
    if 'high' in observations:
        highs = observations['high']
        highest = highs.index(max(highs)) + 1
    if 'low' in observations:
        lows = observations['low']
        lowest = lows.index(min(lows)) + 1
    if source_id == 'QLIB::IMAX':
        return highest / WINDOW, 'FINITE'
    if source_id == 'QLIB::IMIN':
        return lowest / WINDOW, 'FINITE'
    return (highest - lowest) / WINDOW, 'FINITE'


def calculate_current_extrema(source_id, context):
    """Use a point-in-time price context with the active project definition."""
    raw, reason = calculate(source_id, context)
    return {
        "source_id": source_id, "raw": raw, "project_version": VERSION,
        "status": "FINITE" if reason == "FINITE" else "HELD", "reason": reason,
        "formal_history_republication": False,
    }
