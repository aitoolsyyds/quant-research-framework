"""Deterministic, non-market artificial bars, memberships and observation evidence."""
from datetime import date,timedelta
from calendar import monthrange
import adapter as a

IDS = tuple('ARTIFICIAL:'+str(501+i) for i in range(10))
OUT = (IDS[0], IDS[1])
D_POS = (225, 239)
M_POS = (42, 43)
def stamp(d, hour):
    return d.isoformat()+f'T{hour:02d}:00:00+00:00'
def dbar(period, i, field, val, ready, state='VALID'):
    return dict(value=val,state=state,unit=a.UNITS[field],currency_basis='USD_FIXED_SNAPSHOT',
                available_at=ready,locator=f'ARTIFICIAL:{period}:{i}:{field}')
def pool(period, members, known):
    return dict(period_id=period,expected_members=list(members),members=list(members),
          unknown_candidates=[],known_at=known,evidence_ref='ARTIFICIAL:QUAL:'+period)

def panel():
    daily=dict(ids=list(IDS),calendar=[],pools=[],rows=[],endpoints=[])
    monthly=dict(ids=list(IDS),calendar=[],pools=[],rows=[],endpoints=[])
    day=date(2022,1,3)
    t=0
    while t<240:
        if day.weekday()<5:
            period=day.isoformat();close=stamp(day,20);ready=stamp(day,21)
            daily['calendar'].append(dict(period_id=period,close_at=close,input_ready_at=ready))
            # Historical old member exits and a distinct member joins inside the nested windows.
            members=IDS[:-1] if t<223 else IDS[:-2]+(IDS[-1],)
            daily['pools'].append(pool(period,members,ready))
            if t in D_POS:
                daily['endpoints'].append(dict(period_id=period,signal_available_at=stamp(day,22),
                  eligible_output_ids=list(OUT),eligibility_known_at=ready))
            for i,sid in enumerate(IDS):
                p=80.+i*7+t/8+((t*t+3*t*i+i*i)%35)/8
                o=p+((t+2*i)%7-3)/8
                c=p+((2*t+i)%9-4)/8
                if t in D_POS:
                    c=128.
                    # Tie at ranks 1/2, then increasing rational price ratios.
                    o=128.+(0 if i in (0,1) else i)
                values=dict(open=o,high=max(o,c)+2.,low=min(o,c)-2.,close=c,
                            volume=float(600+13*t+37*i+((t*t+i*t)%91)))
                fields={name:dbar(period,i,name,v,ready) for name,v in values.items()}
                if t==D_POS[1] and i==3:
                    fields['open']=dbar(period,i,'open',None,ready,'SOURCE_NULL')
                if t==D_POS[1] and i==1:
                    fields['high']=dbar(period,i,'high',None,ready,'UNKNOWN_QUALITY')
                daily['rows'].append(dict(security_id=sid,index=t,fields=fields))
            t+=1
        day+=timedelta(days=1)
    census=[]
    # Distinct native observed ages at t=42 / 43, including 23 -> 24 for first name.
    starts=(20,18,16,14,12,10,8,6,4,2)
    for t in range(44):
        year,m=divmod(2019*12+t,12);m+=1
        part=f'{year:04d}{m:02d}';day=date(year,m,monthrange(year,m)[1]);close=stamp(day,20)
        nextday=day+timedelta(days=1);ready=stamp(nextday,21);signal=stamp(nextday,22)
        monthly['calendar'].append(dict(period_id=part,close_at=close,input_ready_at=ready))
        members=IDS[:-1] if t<=42 else IDS[:-2]+(IDS[-1],)
        monthly['pools'].append(pool(part,members,ready))
        if t in M_POS:monthly['endpoints'].append(dict(period_id=part,signal_available_at=signal,
                   eligible_output_ids=list(OUT),eligibility_known_at=ready))
        for i,sid in enumerate(IDS):
            observed=t>=starts[i] and not(i==4 and t==23)
            y,mo=divmod(2019*12+starts[i],12)
            age=dict(vendor_left_censored=False,vendor_history_origin=f'{y:04d}-{mo+1:02d}-01',
                units=a.A.UNITS.copy(),nominal_price_quality_ready=True,last_observed_closeunadj=20.+i,
                monthly_price_index_return_last_observed=0.01*(i+1),monthly_return_status=0,
                endpoint_field_issue_mask=0,assumed_available_at=ready) if observed else None
            census.append(dict(security_id=sid,month=part,state='OBSERVED' if observed else 'CONFIRMED_NO_OBSERVATION',
                   known_at=ready,locator=f'ARTIFICIAL:CENSUS:{i}:{part}',age_row=age))
            # Distinct positive month-on-month series. Month price-index supply is
            # separate from the observation census, with explicit per-purpose status.
            v=float(100*(1+(i+1)/80)**t)
            state='VALID' if observed else 'SOURCE_NULL'
            fs=dict(price_index=dbar(part,i,'price_index',v if observed else None,ready,state),
                monthly_volume=dbar(part,i,'monthly_volume',float(500-i*25+t) if observed else None,ready,state))
            monthly['rows'].append(dict(security_id=sid,index=t,fields=fs))
    return dict(origin='ARTIFICIAL',daily=daily,monthly=monthly,observation_census=census)

def requests(doc, sources=a.SOURCES, ids=OUT):
    out=[]
    for s in sources:
        f='daily' if s.startswith('FORMULAIC101:') else 'monthly'
        for sched in doc[f]['endpoints']:
            out.append(dict(source_id=s,period_id=sched['period_id'],security_ids=list(ids)))
    return out
