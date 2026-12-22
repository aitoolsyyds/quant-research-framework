"""Independent calendar-driven Decimal formulas; no production kernel imports."""
from decimal import Decimal, localcontext
import math
import pandas as pd


def reference_value(source_id, frame, period_id, calendar, exceptions=()):
    t=pd.Period(str(period_id),freq='M')
    sessions=[pd.Timestamp(d) for d in calendar.session_date]
    monthly={}
    for date in sessions:
        monthly.setdefault(date.to_period('M'),[]).append(date)
    source={pd.Timestamp(r['date']):r for r in frame.to_dict('records')}
    return_ranges={'OSAP:2026.10:Mom6m':(6,1),'JKP153:ret_6_1':(6,1),
                   'JKP153:ret_3_1':(3,1),'JKP153:ret_60_12':(60,12),
                   'OSAP:2026.10:LRreversal':(37,13)}
    if source_id in return_ranges:
        j,i=return_ranges[source_id]
        dates=[monthly[t-k][-1] for k in range(j,i-1,-1)]
        fields=['closeadj']
    elif source_id.endswith(':DolVol'):
        dates=monthly[t-2];fields=['volume','close']
    elif source_id.endswith(':High52'):
        dates=[d for m in pd.period_range(t-11,t,freq='M') for d in monthly[m]];fields=['close']
    elif source_id.endswith(':VolSD'):
        dates=[d for m in pd.period_range(t-35,t,freq='M') for d in monthly[m]];fields=['volume']
    elif source_id=='TALIB::STDDEV':
        pos=sessions.index(monthly[t-1][-1]);dates=sessions[pos-21:pos+1];fields=['closeadj']
    else:
        ds=monthly[t];pos=sessions.index(ds[0]);dates=[sessions[pos-1],*ds];fields=['closeadj']
    missing=[d for d in dates if d not in source]
    if missing:return {'raw':None,'reason':'MISSING_EXPECTED_INPUT_ROWS','dates':[str(d.date()) for d in dates]}
    rows=[source[d] for d in dates]
    for n,row in enumerate(rows):
        for f in fields:
            if source_id.endswith(':DolVol') and f=='close' and n!=len(rows)-1:continue
            x=float(row[f])
            if not math.isfinite(x) or (x<0 if f=='volume' else x<=0):
                return {'raw':None,'reason':'INVALID_REQUIRED_FIELD'}
    if 'closeadj' in fields:
        sid=rows[0]['security_id']
        if any(e['security_id']==sid and dates[0].date()<=pd.Timestamp(e['event_date']).date()<=dates[-1].date() for e in exceptions):
            return {'raw':None,'reason':'UNRESOLVED_DEPENDENT_RIGHTS_WINDOW'}
    dec=lambda x:Decimal(str(x))
    with localcontext() as ctx:
        ctx.prec=42
        if source_id in return_ranges:
            # Product of month returns is independent of the production endpoint
            # ratio, with 42-digit arithmetic on the exported source decimals.
            p=[dec(r['closeadj']) for r in rows]
            value=Decimal(1)
            for a,b in zip(p[:-1],p[1:]):value*=b/a
            value-=1
        elif source_id.endswith(':High52'):
            value=dec(rows[-1]['close'])/max(dec(r['close']) for r in rows)
        elif source_id.endswith(':DolVol'):
            amount=sum((dec(r['volume']) for r in rows),Decimal(0))*dec(rows[-1]['close'])
            if amount<=0:return {'raw':None,'reason':'LOG_DOMAIN_INVALID'}
            value=amount.ln()
        elif source_id.endswith(':VolSD'):
            volumes=[]
            for month in pd.period_range(t-35,t,freq='M'):
                volumes.append(sum((dec(source[d]['volume']) for d in monthly[month]),Decimal(0)))
            mean=sum(volumes)/Decimal(36)
            value=(sum((x-mean)**2 for x in volumes)/Decimal(35)).sqrt()
        else:
            prices=[dec(r['closeadj']) for r in rows]
            returns=[b/a-1 for a,b in zip(prices[:-1],prices[1:])]
            if source_id=='TALIB::STDDEV':
                mean=sum(returns)/Decimal(21)
                value=(sum((x-mean)**2 for x in returns)/Decimal(21)).sqrt()
            else:value=max(returns)
        available=max(pd.Timestamp(r['available_at']) for r in rows)
        return {'raw':float(value),'decimal':str(value),'reason':'',
                'input_start':str(dates[0].date()),'input_end':str(dates[-1].date()),
                'dates':[str(d.date()) for d in dates],
                'source_row_ids':[int(r['source_row_id']) for r in rows],
                'latest_available_at':available.isoformat()}
