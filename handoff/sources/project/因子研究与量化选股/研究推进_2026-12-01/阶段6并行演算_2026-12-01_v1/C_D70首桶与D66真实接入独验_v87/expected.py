"""Independent D70 reference reconstruction from typed A73 input, NumPy only."""
from datetime import date, datetime
import math
import numpy as np

EPOCH=date(1970,1,1)
LEFT=(date(1997,12,31)-EPOCH).days
YEAR2020=(date(2020,12,31)-EPOCH).days
COLUMNS=('native_security_id','date','source_row_id','field_issue_mask','assumed_available_at',
        'carrier_physical_ordinal','closeadj','closeunadj','open','high','low','close','volume',
        'published_at','available_at')
VALUE_FIELDS=COLUMNS[6:13]
MONTH_NAMES=('permaticker','month','source_observed_month_row','source_daily_rows','vendor_observed_month_count',
    'vendor_history_origin','vendor_left_censored','first_observed_date','last_observed_date','last_observed_closeadj',
    'last_observed_closeunadj','nominal_price_quality_ready','last_price_is_calendar_final_session',
    'monthly_price_index_return_last_observed','monthly_return_status','endpoint_source_row_id',
    'previous_month_endpoint_source_row_id','endpoint_typed_bucket_physical_ordinal','endpoint_field_issue_mask','assumed_available_at')
BETA_NAMES=('permaticker','date','price_index_return','return_status','source_row_id','previous_source_row_id',
            'typed_bucket_physical_ordinal','previous_typed_bucket_physical_ordinal','field_issue_mask',
            'assumed_available_at','session_ordinal')
DAILY_NAMES=('permaticker','date','source_row_id','field_issue_mask','assumed_available_at','typed_bucket_physical_ordinal',
            *VALUE_FIELDS,'available_at','published_at')


def int_day(s):
    return (date.fromisoformat(s)-EPOCH).days


def ns(s):
    return int(datetime.fromisoformat(s).timestamp())*10**9


def market_positions(raw, sessions, score):
    """Sort the source rows independently and map explicit session/prev links."""
    days={int_day(r['session_date']):i for i,r in enumerate(sessions)}
    close={int_day(a['session_date']):ns(b['close']) for a,b in zip(sessions,sessions[1:])}
    month_end={r['session_date'][:7]:int_day(r['session_date']) for r in sessions}
    native=raw['native_security_id'][0]
    d=raw['date'][0]
    ix=np.lexsort((raw['source_row_id'][0],d,native))
    group={}
    for i in ix:
        group.setdefault(int(native[i]),[]).append(int(i))
    if any(len(m)!=len({int(d[i]) for i in m}) for m in group.values()):
        raise ValueError('independent duplicate native/date')
    times,time_valid=raw['assumed_available_at']
    adjusted,adj_valid=raw['closeadj']
    masks,ms_valid=raw['field_issue_mask']
    mask_ok=ms_valid & ((masks&800)==0)
    p_ok=adj_valid & np.isfinite(adjusted) & (adjusted>0)
    ready=np.array([bool(ok and 0<t<=score and t==close.get(int(day),-1)) for day,t,ok in zip(d,times,time_valid,strict=True)])
    return group,days,month_end,mask_ok,p_ok,ready


def from_cells(values):
    mask=np.array([v is not None for v in values],bool)
    if mask.all():
        return np.asarray(values),mask
    return np.asarray([v if v is not None else 0 for v in values]),mask


def beta(raw, group, days, mask_ok, p_ok, ready, score):
    day=raw['date'][0]
    price=raw['closeadj'][0]
    out={k:[] for k in BETA_NAMES}
    seam=0
    for native, indices in group.items():
        for k,i in enumerate(indices):
            d=int(day[i])
            if d<=YEAR2020:
                continue
            pos=days.get(d)
            prev=indices[k-1] if k else None
            if prev is None:
                state=1
            elif pos is None or days.get(int(day[prev]))!=pos-1:
                state=2
            elif not mask_ok[i]:
                state=3
            elif not mask_ok[prev]:
                state=4
            elif not all(raw['assumed_available_at'][1][j] and 0<raw['assumed_available_at'][0][j]<=score for j in (i,prev)):
                state=5
            elif not p_ok[i] or not p_ok[prev]:
                state=6
            elif not ready[i] or not ready[prev]:
                state=5
            else:
                state=0
            if prev is not None and int(day[prev])<=YEAR2020:
                seam+=1
            get=lambda f,j:None if j is None or not raw[f][1][j] else int(raw[f][0][j])
            values=(native,d,float(price[i])/float(price[prev])-1 if state==0 else None,state,
                    get('source_row_id',i),get('source_row_id',prev),get('carrier_physical_ordinal',i),
                    get('carrier_physical_ordinal',prev),get('field_issue_mask',i),get('assumed_available_at',i),pos)
            for name,val in zip(BETA_NAMES,values,strict=True):out[name].append(val)
    return {k:from_cells(v) for k,v in out.items()},seam


def month_number(s):
    return int(s[:4])*12+int(s[5:7])


def months(raw, group, month_targets, month_end, mask_ok, p_ok, ready):
    days=raw['date'][0]
    mo=days.astype('datetime64[D]').astype('datetime64[M]').astype(str)
    output={k:[] for k in MONTH_NAMES}
    for native, idx in group.items():
        if native not in month_targets:
            continue
        partitions={}
        for i in idx:
            partitions.setdefault(mo[i],[]).append(i)
        previous=None
        last_month=None
        start=int(days[idx[0]])
        def get(field,i):
            return None if i is None or not raw[field][1][i] else raw[field][0][i].item()
        for offset,(month, rows) in enumerate(partitions.items(),start=1):
            i=rows[-1]
            nominal=get('closeunadj',i)
            adjusted=get('closeadj',i)
            fieldmask=get('field_issue_mask',i)
            if previous is None:
                state=1
            elif month_number(month)-month_number(last_month)!=1:
                state=2
            elif not mask_ok[i]:
                state=3
            elif not mask_ok[previous]:
                state=4
            elif not ready[i] or not ready[previous]:
                state=5
            elif not p_ok[i] or not p_ok[previous]:
                state=6
            else:
                state=0
            nominal_ok=(nominal is not None and math.isfinite(nominal) and nominal>0
                        and fieldmask is not None and (fieldmask&832)==0 and ready[i])
            values=(native,month,True,len(rows),offset,start,start==LEFT,int(days[rows[0]]),
                int(days[i]),adjusted,nominal,nominal_ok,int(days[i])==month_end.get(month),
                adjusted/get('closeadj',previous)-1 if state==0 else None,state,get('source_row_id',i),
                get('source_row_id',previous),get('carrier_physical_ordinal',i),fieldmask,get('assumed_available_at',i))
            for field,val in zip(MONTH_NAMES,values,strict=True):output[field].append(val)
            previous,last_month=i,month
    return {k:from_cells(v) for k,v in output.items()}
