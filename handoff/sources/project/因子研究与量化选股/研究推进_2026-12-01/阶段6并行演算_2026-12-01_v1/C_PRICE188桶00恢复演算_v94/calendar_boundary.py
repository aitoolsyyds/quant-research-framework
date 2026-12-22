"""Normalize equivalent source text without changing any XNAS time instant."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
N=H.parent

def normalize(s):
    clock=datetime.fromisoformat(s)
    if clock.utcoffset() is None or clock.microsecond!=0:
        raise ValueError('PUBLIC_CALENDAR_REQUIRES_SECOND_PRECISION_AWARE_TIME')
    normalized=clock.isoformat(timespec='seconds')
    if datetime.fromisoformat(normalized)!=clock:
        raise ValueError('CALENDAR_INSTANT_CHANGED')
    return normalized

def preflight(api, calendar, raw_clocks):
    checks=[api.engine.finite.CLOCK(normalize(s))==datetime.fromisoformat(s) for s in raw_clocks]
    if not (len(checks)==201 and all(checks) and len(calendar)==200):
        raise ValueError('PUBLIC_CLOCK_201_EQUIVALENCE')
    # A public synthetic cell drives the legacy prepare path with the full
    # real public calendar. This is not a REAL-market calculation.
    from datetime import date
    d=date.fromisoformat(calendar[-1]['date'])
    values=dict(open=98.0,high=104.0,low=96.0,close=100.0,closeadj=101.0,closeunadj=100.0,volume=1000.0)
    row=dict(origin=api.origin,security_id='SHARADAR:1', date=d.isoformat(),present=True,
             values=values,quality=dict.fromkeys(values,True),observed_null=[],field_issue_mask=0,
             assumed_available_at=calendar[-1]['ready_at'],actual_published_at=None,actual_available_at=None,
             locator='SYNTHETIC_A61:P:0:0:0')
    prov=dict(origin=api.origin,snapshot='B54_FIXTURE_C94_CALENDARCHECK',calendar_id='B54_FIXTURE_C94_XNAS',
             open_projection_sha='0'*64,base_supply_sha='1'*64)
    packet=api.prepare(1,calendar,{d:row},{(1,d,0):values['open']},provenance=prov)
    if len(packet.context.cal)!=200 or packet.context.cal[-1]['ready_at']!=calendar[-1]['ready_at']:
        raise ValueError('LEGACY_PREPARE_CALENDAR_DRIFT')
    return dict(public_calendar_clocks=201, equivalent_instants=201, synthetic_prepared_sessions=200,
                synthetic_origin=api.origin,first_raw=raw_clocks[0],last_raw=raw_clocks[-1],
                last_normalized=calendar[-1]['ready_at'],actual_cache_reads=0)
