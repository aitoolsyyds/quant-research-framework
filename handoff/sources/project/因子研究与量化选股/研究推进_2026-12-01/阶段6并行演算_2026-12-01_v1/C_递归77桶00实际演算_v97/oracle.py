"""Literal exact-rational EMA30 and Wilder RSI14 on a shared close vector."""
from datetime import date
from fractions import Fraction
import math
import struct

SEED='2018-01-02'
POLICY=dict(seed=SEED,ema_period=30,rsi_period=14,source_first='2018-01-02',
    ema_init='mean first 30 closes; alpha=2/31 thereafter',
    rsi_init='mean 14 gain/loss changes; Wilder 13/14 update; project flat50',
    atol=1e-12,rtol=1e-12,nonfinite='intact fixed grid; null/invalid no reset; unknown or late held')

def pack(x):
    return None if x is None else [hex(x.numerator),hex(x.denominator)]

def reference(rows,cal,signal):
    by={r['date']:r for r in rows}
    cells=[]; prices=[]
    for day in cal:
        d=day['date']; r=by.get(date.fromisoformat(d))
        if r is None:
            cells.append(dict(date=d,clock=day['ready_at'],state='NO_OBSERVATION',locator=None,close_bits=None))
            continue
        v=r['close']; t=r['assumed_available_at']
        state=('UNKNOWN_CLOCK' if t is None else 'LATE_CLOCK' if t>signal else
               'SOURCE_NULL' if v is None else 'KNOWN_INVALID' if (r['field_issue_mask']&776 or
                 not math.isfinite(v) or v<=0) else 'VALID')
        loc=[r[k] for k in ('source_namespace_id','original_row_group','original_row_offset','source_row_id')]
        cells.append(dict(date=d,clock=None if t is None else t.isoformat(),state=state,locator=loc,
                          close_bits=None if v is None else struct.pack('>d',v).hex()))
        if state=='VALID': prices.append(Fraction.from_float(v))
    ema=rsi=None
    if len(prices)==len(cells):
        ema=sum(prices[:30],Fraction(0))/30
        for p in prices[30:]:
            ema+=Fraction(2,31)*(p-ema)
        changes=[a-b for a,b in zip(prices[1:],prices[:-1])]
        gain=sum((max(x,0) for x in changes[:14]),Fraction(0))/14
        loss=sum((max(-x,0) for x in changes[:14]),Fraction(0))/14
        for d in changes[14:]:
            gain=(13*gain+max(d,0))/14
            loss=(13*loss+max(-d,0))/14
        # Frozen pinned C reference compares the nonnegative total to exact zero.
        # Tiny nonzero price changes must remain eligible for the ratio.
        denom=gain+loss
        rsi=Fraction(50) if denom==0 else 100*gain/denom
    state=('FINITE' if ema is not None else 'HELD' if any(
           c['state'] in ('UNKNOWN_CLOCK','LATE_CLOCK') for c in cells) else 'SOURCE_NULL')
    return dict(cells=cells,expected={'TALIB::EMA':pack(ema),'TALIB::RSI':pack(rsi)},state=state)

def as_float(value):
    if value is None:return None
    return float(Fraction(*[int(x,16) for x in value]))
