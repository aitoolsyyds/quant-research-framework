"""Independent TALIB RSI reference transcribed from the pinned upstream C source.

NOT used to produce pilot values. It exists only to check the native output.

Transcription of the pinned
``technical/sources/pinned/ta_codegen/input/rsi/rsi.c`` (the same file the
pinned reference library compiles) with ``unstablePeriod == 0``:

  * initialization: seed value = inReal[start], then ``period`` changes are summed
    into prevGain/prevLoss with ``gain = max(diff, 0)`` and
    ``loss = gain - diff`` (so a loss is exactly ``-diff``);
  * each later step multiplies both accumulators by (period-1), adds gain and loss
    unconditionally, then scales both by 1/period;
  * the value is ``100 * prevGain / (prevGain + prevLoss)``; an exactly zero total
    answers the neutral 50 (issue #480), never 0/0.
"""


def ta_rsi_last(closes, lookback_total=14, opt_in_time_period=14):
    """RSI value the pinned rsi.c emits for the last bar (UNSTABLE_PERIOD 0)."""
    n = len(closes)
    start_idx = max(0, lookback_total)
    if start_idx > n - 1:
        return None
    period = opt_in_time_period
    inv_period = 1.0 / float(period)
    today = start_idx - lookback_total
    prev_value = float(closes[today])
    prev_gain = prev_loss = 0.0
    today += 1
    for _ in range(period):
        value = float(closes[today])
        today += 1
        diff = value - prev_value
        gain = diff if diff > 0.0 else 0.0
        prev_value = value
        prev_gain += gain
        prev_loss += gain - diff
    prev_loss *= inv_period
    prev_gain *= inv_period
    total = prev_gain + prev_loss
    last = (100.0 * (prev_gain / total)) if total > 0.0 else 50.0
    while today <= n - 1:
        value = float(closes[today])
        today += 1
        diff = value - prev_value
        gain = diff if diff > 0.0 else 0.0
        prev_value = value
        prev_loss *= (period - 1)
        prev_gain *= (period - 1)
        prev_gain += gain
        prev_loss += gain - diff
        prev_loss *= inv_period
        prev_gain *= inv_period
        total = prev_gain + prev_loss
        last = (100.0 * (prev_gain / total)) if total > 0.0 else 50.0
    return last


def talib_rsi14(closes, seed_idx=0, endpoint_idx=None):
    """RSI(14) at ``endpoint_idx`` for a series whose seed is ``seed_idx``."""
    if endpoint_idx is None:
        endpoint_idx = len(closes) - 1
    series = [float(c) for c in closes[seed_idx:endpoint_idx + 1]]
    return ta_rsi_last(series)
