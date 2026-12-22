"""Expected producer encoding, built from independent oracle/input cells only.

No A18 or D predictor/consumer/policy imports. Enumerations are explicit metadata
bindings; mathematical values come from the frozen C reference.
"""
from datetime import datetime
import math
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from reference import month,price_filter

M={0:'VALID',1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}
POLICY='V16_UNKNOWN_NOT_SOURCE_NULL_v1'
SIGNAL='2021-01-04T21:00:00+00:00'


def location(r):return None if r is None else dict(kind='monthly',bucket=r['v16_bucket'],file_ordinal=r['v16_file_ordinal'])


def state(r):
    if r is None:return 'NO_OBSERVED_MONTH','NO_CARRIER'
    code=r['monthly_return_status'];v=r['monthly_price_index_return_last_observed'];at=r['assumed_available_at'];mask=r['endpoint_field_issue_mask']
    if type(code)is not int or code not in M:return 'HELD','UNKNOWN_STATUS_CODE'
    if at is None:return 'HELD','CLOCK_UNKNOWN'
    at=datetime.fromisoformat(str(at))
    if at.tzinfo is None:return 'HELD','CLOCK_UNKNOWN'
    if at>datetime.fromisoformat(SIGNAL):return 'HELD','CLOCK_AFTER_DECISION'
    if type(mask)is not int or mask<0:return 'HELD','MASK_UNKNOWN'
    if code==0:
        if v is None or isinstance(v,bool)or not math.isfinite(v):return 'HELD','VALID_CODE_VALUE_CONTRADICTION'
        if mask&800:return 'HELD','VALID_CODE_CLOSEADJ_MASK_CONTRADICTION'
        return 'VALID','VALID'
    return ('HELD','REJECTED_CODE_VALUE_CONTRADICTION')if v is not None else('HELD',M[code])


def expected_age(own,census):
    sid=own['permaticker'];r=census.cells.get((sid,'2020-12'))
    z=dict(permaticker=sid,month='2020-12',version=own['project_version'],value=own['raw_value'],decision_at=SIGNAL)
    z['status']={'EXCLUDED_NATIVE_VENDOR_LEFT_BOUNDARY':'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'}.get(own['reason'],own['reason'])
    if r is not None:
        z.update(input_ordinal=r['endpoint_source_row_id'],input_locator=location(r),assumed_available_at=r['assumed_available_at'],vendor_origin=str(r['reconstructed_vendor_origin']),left_censored=r['vendor_left_censored'])
    z.update(source_id='OSAP:2026.10:FirmAge',actual_available_at=None,actual_published_at=None,availability_basis='ASSUMED_NEXT_XNAS_SESSION_ONLY',output_scope='TARGET_POOL'if own['scope_tag']=='target'else'FIXED_DIAGNOSTIC_NOT_FAM_REFERENCE')
    return z


def expected_fam(own,census):
    sid=own['permaticker'];r=census.cells.get((sid,'2020-12'));t=month('2020-12')
    z=dict(permaticker=sid,month='2020-12',version=own['project_version'],value=own['raw_value'],lag_month_indices=list(range(t-1,t-6,-1)))
    reason=own['reason'];reason='NO_OBSERVED_TARGET_MONTH'if reason=='NO_OBSERVED_MONTH'else reason
    z['status']=reason
    if r is not None:z.update(age=r['reconstructed_observed_count'],left_censored=r['vendor_left_censored'],input_locator=location(r))
    if own['rank_reference_n'] is not None:
        z.update(age_quintile=own['age_quintile'],rank_reference_n=own['rank_reference_n'])
        deps=[]
        for lag in range(1,6):
            y,m=divmod(t-lag,12);old=census.cells.get((sid,f'{y:04d}-{m+1:02d}'))
            s=price_filter(old)if old is not None else'NO_OBSERVED_LAG_MONTH'
            deps.append(dict(month_index=t-lag,status=s,locator=location(old)))
        z['dependencies']=deps
    rawdeps=[];times=[]
    for lag in range(6):
        y,m=divmod(t-lag,12);old=census.cells.get((sid,f'{y:04d}-{m+1:02d}'))
        s,why=state(old)
        rawdeps.append(dict(month_index=t-lag,state=s,reason=why,locator=location(old)))
        if old is not None:times.append(old['assumed_available_at'])
    if own['pool_control_assumed_available_at']:times.append(own['pool_control_assumed_available_at'])
    z.update(return_states=rawdeps,latest_input_assumed_available_at=max(times)if times else None,actual_available_at=None,actual_published_at=None,policy=POLICY,source_id='OSAP:2026.10:FirmAgeMom',decision_at=SIGNAL,availability_basis='ASSUMED_NEXT_XNAS_SESSION_ONLY')
    return z


def expected_typed(record,lane):
    return dict(source_id=record['source_id'],permaticker=record['permaticker'],month=record['month'],definition_version=record['version'],raw_value=None if record['value']is None else float(record['value']),status=record['status'],decision_at=SIGNAL,assumed_available_at=record.get('latest_input_assumed_available_at',record.get('assumed_available_at')),actual_available_at=None,actual_published_at=None,lane=lane)
