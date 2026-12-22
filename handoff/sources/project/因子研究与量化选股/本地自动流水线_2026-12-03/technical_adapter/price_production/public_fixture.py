"""Deterministic invented quotes exercising annual output selection."""
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction

import numpy as np
from batch import mask_from_carrier

NATIVE=700035
DAYS=['2017-12-29','2018-12-28','2018-12-31','2019-01-02','2019-01-03','2019-01-04']
EXPECTED=['2017-12-29','2018-12-31','2019-01-03','2019-01-04']
MASK=(1,2,1,0,1,1)


def fixture(origin):
    start=date(1997,12,31)
    stop=date(2019,1,8)
    raw, cal=[],[]
    sessions=[]
    day=start
    while day<=stop:
        if day.weekday()<5 and day not in (date(2018,1,1),date(2019,1,1)):
            sessions.append(day)
        day+=timedelta(days=1)
    def clock(d):
        return datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
    obs={}
    for i,(d,next_day) in enumerate(zip(sessions,sessions[1:])):
        row=dict(date=d.isoformat(),close_at=clock(d).isoformat(),ready_at=clock(next_day).isoformat())
        cal.append(row)
        obs[row['date']]=(clock(next_day),str(next_day))
        if d<date(2017,1,1):
            continue
        close=float(i+80)/4
        fields=dict(open=close+.25,high=close+1,low=close-1,close=close,
                    closeadj=close,closeunadj=close,volume=float(1000+i%13))
        raw.append(dict(native_security_id=NATIVE,date=d,source_namespace_id=1,source_row_id=i,
            original_row_group=0,original_row_offset=i,field_issue_mask=0,assumed_available_at=clock(next_day),
            published_at=None,available_at=None,**fields,**{k+'_purpose_quality_ready':True for k in fields},
            **{k+'_domain_ready':True for k in fields}))
    appointments=[]
    for d in DAYS:
        ready,next_day=obs[d]
        appointments.append(dict(observation_session=d,decision_session=next_day,quote_ready_at=ready.isoformat(),
             qualification_asof_at=ready.isoformat(),score_at=(ready+timedelta(seconds=1)).isoformat(),
             actual_available_at=None,actual_published_at=None))
    state={'native':np.array([NATIVE],dtype='int64'),'date':np.array([r['decision_session'] for r in appointments]),
           'state':np.array([[x] for x in MASK],dtype='uint8')}
    index=dict(policy='C136_YEARLY_D66_COMPATIBLE_V1',state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},
               appointments=appointments,actual_published_at=None,actual_available_at=None)
    provenance=dict(origin=origin,snapshot='B54_FIXTURE_C125',calendar_id='B54_FIXTURE_C125_CAL',
                    open_projection_sha='0'*64,base_supply_sha='1'*64)
    chosen=mask_from_carrier(NATIVE,state,index,appointments)
    assert chosen==EXPECTED
    return cal,raw,provenance,appointments,chosen


def ema_literal(raw,endpoint):
    seq=[Fraction.from_float(row['close']) for row in raw if '2018-01-02'<=str(row['date'])<=endpoint]
    assert len(seq)>=30
    v=sum(seq[:30],Fraction())/30
    for x in seq[30:]:
        v+=Fraction(2,31)*(x-v)
    return float(v)
