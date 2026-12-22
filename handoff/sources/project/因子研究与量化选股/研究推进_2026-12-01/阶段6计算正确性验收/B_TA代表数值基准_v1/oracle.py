"""Independent exact binary-input rational oracle, artificial small cases only."""
from fractions import Fraction
import math
VERSION='ta-independent-fraction-window-closed-form.1'
def _period(kind,period):
    low=1 if kind=='SMA' else 2
    if type(period)is not int or not low<=period<=100000:raise ValueError('exact supported integer period required')
def _value(x):
    if x is None:return None
    if isinstance(x,bool):raise ValueError('bool is not real input')
    x=float(x)
    return Fraction.from_float(x) if math.isfinite(x) else None
def _segment(kind,values,period):
    n=len(values);out=[None]*n
    if kind=='SMA':
        # Re-sum each complete window exactly; no rolling subtotal.
        for i in range(period-1,n):out[i]=sum(values[i-period+1:i+1],Fraction(0))/period
    else:
        if n<=period:return out
        changes=[values[i]-values[i-1] for i in range(1,n)]
        up=[max(c,Fraction(0)) for c in changes];down=[max(-c,Fraction(0)) for c in changes]
        seed_g=sum(up[:period],Fraction(0))/period;seed_l=sum(down[:period],Fraction(0))/period
        decay=Fraction(period-1,period)
        # Expanded weighted sum, not the production carried-state recurrence.
        for t in range(period,n):
            k=t-period
            gain=decay**k*seed_g+sum((decay**(t-j)*up[j-1]/period for j in range(period+1,t+1)),Fraction(0))
            loss=decay**k*seed_l+sum((decay**(t-j)*down[j-1]/period for j in range(period+1,t+1)),Fraction(0))
            out[t]=100*gain/(gain+loss) if gain+loss else Fraction(50)
    return out
def exact(kind,values,period=None,valid_mask=None):
    if kind not in ('SMA','RSI'):raise ValueError('only SMA/RSI oracle')
    period=(30 if kind=='SMA' else 14) if period is None else period;_period(kind,period)
    values=list(values);valid_mask=[True]*len(values) if valid_mask is None else list(valid_mask)
    if len(valid_mask)!=len(values) or any(type(v)is not bool for v in valid_mask):raise ValueError('exact bool mask required')
    out=[None]*len(values);reasons=['WARMUP_INITIAL']*len(values);seg=[];indices=[];after_gap=False
    def flush():
        result=_segment(kind,seg,period)
        for i,r in zip(indices,result):
            out[i]=r
            reasons[i]='VALUE' if r is not None else ('WARMUP_AFTER_GAP' if after_gap else 'WARMUP_INITIAL')
    for i,(v,valid) in enumerate(zip(values,valid_mask)):
        f=_value(v)
        if f is None or not valid:
            flush();seg=[];indices=[];reasons[i]='GAP_INVALID_OR_INCOMPLETE';after_gap=True
        else:seg.append(f);indices.append(i)
    flush()
    return out,reasons
def evaluate(kind,values,period=None,valid_mask=None):
    exact_values,reasons=exact(kind,values,period,valid_mask)
    return {'values':[None if v is None else float(v) for v in exact_values],
            'reasons':reasons,'period':period if period is not None else (30 if kind=='SMA' else 14),
            'window_units':'input_bars','oracle_version':VERSION}
