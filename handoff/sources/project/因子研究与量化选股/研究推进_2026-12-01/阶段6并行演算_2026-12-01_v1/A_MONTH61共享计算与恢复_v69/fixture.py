"""Fresh public synthetic observations with causal clock and locator counterexamples."""
from calendar import monthrange
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pyarrow as pa

from supply import FIELDS, MASKS, sha, wire

NATIVES=(800008,800027)
OVERLAY=800027


def at(d):
    return datetime.combine(d,time(21,tzinfo=timezone.utc))


def fixture_inputs(engine,schema):
    days=set()
    for year in range(1997,2021):
        for m in range(1,13):
            d=date(year,m,monthrange(year,m)[1])
            if d>=date(1997,12,31):
                while d.weekday()>4:
                    d-=timedelta(days=1)
                days.add(d)
    start=date(2018,1,1)
    while start<=date(2021,1,4):
        if start.weekday()<5:
            days.add(start)
        start+=timedelta(days=1)
    days=sorted(days)
    session=[]
    ends={}
    for a,b in zip(days,days[1:]):
        session.append(dict(date=a.isoformat(),close_at=at(a).isoformat(),input_ready_at=at(b).isoformat()))
        if a.month!=b.month:
            ends[a.strftime('%Y%m')]=(a,at(b))
    rows=[]
    targets=[]
    obs_end={}
    for n in NATIVES:
        for p in ('201001','201912','202001','202012'):
            endpoint,ready=ends[p]
            score=ready+timedelta(seconds=1)
            if n==OVERLAY and p=='201001':
                continue
            targets.append(dict(native_security_id=n,period_id=p,observation_end=endpoint.isoformat(),
                score_at=score.isoformat(),qualification_model_clock=score.isoformat(),actual_published_at=None,
                origin='B5_ORDINARY_OVERLAY' if n==OVERLAY else 'TYPED_BUCKET8',raw_keys=61))
            obs_end[str(n)]=endpoint.isoformat()
    rf=[dict(month=month,state='VALID',value=Decimal('0.03125') if i%2 else Decimal('0.0625'),
              assumed_available_at=ready.isoformat(),locator=f'{engine.prefix}RF:FIXTURE:{i}')
        for i,(month,(_,ready)) in enumerate(ends.items())]
    ff=[dict(date=s['date'],state='KNOWN',market_nonmissing=True,
              assumed_available_at=ends[s['date'][:7].replace('-','')][1].isoformat(),
              locator=f'{engine.prefix}FF3:FIXTURE:{i}') for i,s in enumerate(session)
        if s['date'][:7].replace('-','') in ends]
    proto=object.__new__(engine.b52.Pilot)
    proto.engine,proto.mod,proto.provenance=engine.api,engine.mod,engine.provenance
    refs=proto.reference_dto(ff,rf)

    identity={}
    for ni,n in enumerate(NATIVES):
        start=len(rows)
        for i,s in enumerate(session):
            day=date.fromisoformat(s['date'])
            if day>date.fromisoformat(obs_end[str(n)]) or (n==OVERLAY and day<date(2019,1,1)):
                continue
            if n==OVERLAY and day==date(2020,1,2):
                continue
            x=64.0+i/8+((i%7)-3)/16+ni
            values=dict(high=x+1.5,low=x-.75,close=x,closeadj=x*1.125,closeunadj=x*2,
                        volume=-0.0 if i%53==0 else float(1200+i))
            mask=0
            if n==OVERLAY and day==ends['202012'][0]:
                values['close']=None
                mask=8
            if n==NATIVES[0] and day==date(2019,12,24):
                values['volume']=float('nan')
                mask=16
            at_=datetime.fromisoformat(s['input_ready_at'])
            if n==OVERLAY and day==ends['202001'][0]:
                at_+=timedelta(seconds=2)
            oid=len(rows)
            row=dict(native_security_id=n,ticker='SYNB' if n==OVERLAY else 'SYNA',date=day,
                     source_row_id=oid,original_row_group=ni,original_row_offset=oid-start,
                     source_namespace_id=ni+1,carrier_row_group=0,carrier_row_offset=oid-start,
                     carrier_physical_ordinal=oid-start,field_issue_mask=mask,source_lastupdated_date=day,
                     assumed_available_at=at_,published_at=None,available_at=None,
                     ordinary_observation_ready=True if n==OVERLAY else None,**values)
            for f in FIELDS:
                v=values[f]
                row[f+'_purpose_quality_ready']=(mask&MASKS[f])==0
                row[f+'_domain_ready']=None if v is None else (
                    v>=0 if f=='volume' else v>0)
            rows.append(row)
        identity[f'{ni+1}:0']=dict(start=0,rows=len(rows)-start)
    ns=dict(overlay_ids=[OVERLAY],original_prefix=[0,identity['1:0']['rows']],original_rows=len(rows),
            overlay_tickers={str(OVERLAY):'SYNB'},separation={str(OVERLAY):'2019-01-01'},carriers=identity)
    table=pa.Table.from_pylist(rows,schema=schema)
    return dict(targets=targets,sources=sorted(engine.catalog),sessions=session,refs=refs,schema=schema,
                namespace=ns,quotes=(table.slice(0,500),table.slice(500)),max_observed=obs_end,expected_rows=len(rows),
                parent_identity=dict(fixture_only=True,recipe_sha256=sha(wire([NATIVES,obs_end,'FIXTURE_V1']))))
