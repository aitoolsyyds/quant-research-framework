"""Vectorized monthly inputs for six accepted lagged units, no outcomes."""
import numpy as np
import pandas as pd

UNITS=['MOM5_COMPLETE_CLOSEADJ_LAG1','RET2_COMPLETE_CLOSEADJ','REV48_COMPLETE_CLOSEADJ',
       'REV24_LAG13_COMPLETE_CLOSEADJ','DOLVOL_MONTHSUM_LAG2_LOG','RETURN_STDDEV21_END_PREVIOUS_MONTH']
REASONS={0:'',1:'MISSING_EXPECTED_INPUT_ROWS',2:'INVALID_REQUIRED_FIELD',
         3:'INPUT_NOT_AVAILABLE_BY_SCORE',4:'UNRESOLVED_DEPENDENT_RIGHTS_WINDOW',5:'LOG_DOMAIN_INVALID'}
NAT=np.iinfo(np.int64).min


class Calendar:
    def __init__(self,frame):
        c=frame.copy().sort_values('session_date')
        self.days=pd.DatetimeIndex(pd.to_datetime(c.session_date)).as_unit('ns')
        self.close=pd.DatetimeIndex(pd.to_datetime(c.close_at,utc=True)).as_unit('ns').asi8
        if self.days.has_duplicates or not np.all(np.diff(self.close)>0):raise ValueError('calendar invalid')
        self.months=pd.period_range('1990-01','2026-12',freq='M')
        self.base=self.months[0].ordinal
        self.day_month=self.days.to_period('M').asi8-self.base
        self.first=np.full(len(self.months),-1,dtype=np.int64)
        self.last=np.full(len(self.months),-1,dtype=np.int64)
        for n in range(len(self.months)):
            a=np.flatnonzero(self.day_month==n)
            if len(a):self.first[n],self.last[n]=a[0],a[-1]
        self.expected=np.maximum(self.last-self.first+1,0)
        self.score=self.close[self.last]+1_000_000_000
        self.day_ns=self.days.asi8

    def month_ids(self,periods):
        return np.array([pd.Period(str(x),freq='M').ordinal-self.base for x in periods],dtype=np.int64)


def calculate(frame,periods,calendar,exceptions=()):
    """One class/all requested months, strict grids. Scalar reference lives in v1."""
    t=calendar.month_ids(periods); n=len(t); m=len(calendar.months)
    out={k:np.full((n,6),NAT,dtype=np.int64) for k in ['latest','start','end']}
    out['raw']=np.full((n,6),np.nan);out['reason']=np.ones((n,6),dtype=np.uint8)
    if frame.empty:return out
    d=frame.sort_values('date')
    if d.permaticker.nunique()!=1 or d.date.duplicated().any():raise ValueError('native class/date guard')
    pos=calendar.days.get_indexer(pd.DatetimeIndex(pd.to_datetime(d.date)).as_unit('ns'))
    if (pos<0).any():raise ValueError('non-session input')
    if getattr(d.available_at.dtype,'tz',None) is None:raise ValueError('availability timezone missing')
    avail=pd.DatetimeIndex(d.available_at).as_unit('ns').asi8
    if (pos+1>=len(calendar.days)).any() or not np.array_equal(avail,calendar.close[pos+1]):
        raise ValueError('availability disagrees with accepted actual-calendar rule')
    mi=calendar.day_month[pos]
    mask=d.field_issue_mask.to_numpy(np.int64)
    tr=d.closeadj.to_numpy(float);cl=d.close.to_numpy(float);vol=d.volume.to_numpy(float)
    baseok=(mask & ((1<<8)|(1<<9)))==0
    tr_ok=np.isfinite(tr)&(tr>0)&baseok&((mask&(1<<5))==0)
    cl_ok=np.isfinite(cl)&(cl>0)&baseok&((mask&(1<<3))==0)
    vo_ok=np.isfinite(vol)&(vol>=0)&baseok&((mask&(1<<4))==0)
    ep=calendar.last
    ep_pos=np.searchsorted(pos,ep)
    ep_clip=np.clip(ep_pos,0,len(pos)-1)
    present=(ep>=0)&(ep_pos<len(pos))&(pos[ep_clip]==ep)
    e_tr=tr[ep_clip];e_cl=cl[ep_clip];e_av=np.where(present,avail[ep_clip],NAT)
    e_tr_ok=present&tr_ok[ep_clip];e_cl_ok=present&cl_ok[ep_clip]
    observed=np.bincount(mi,minlength=m)
    invalid_volume=np.bincount(mi,weights=(~vo_ok).astype(int),minlength=m)
    monthly_volume=np.bincount(mi,weights=np.where(np.isfinite(vol),vol,0.),minlength=m)
    month_present=(observed==calendar.expected)&(calendar.expected>0)
    month_volume_ok=month_present&(invalid_volume==0)
    monthly_av=np.full(m,NAT,dtype=np.int64)
    np.maximum.at(monthly_av,mi,avail)
    score=calendar.score[t]
    sid='SHARADAR:'+str(int(d.permaticker.iloc[0]))

    def finish(col,raw,pres,good,latest,start,end,rights=False,domain=None):
        reason=np.zeros(n,dtype=np.uint8)
        reason[~pres]=1;reason[pres&~good]=2
        timing=(latest!=NAT)&(latest<=score)
        reason[pres&good&~timing]=3
        if rights:
            for e in exceptions:
                if e['security_id']!=sid:continue
                event=pd.Timestamp(e['event_date']).value
                hit=(start<=event)&(event<=end)&(reason==0)
                reason[hit]=4
        if domain is not None:reason[(reason==0)&~domain]=5
        raw=np.where(reason==0,raw,np.nan)
        if np.any((reason==0)&~np.isfinite(raw)):raise ValueError('finite output contract')
        out['raw'][:,col]=raw;out['reason'][:,col]=reason
        out['latest'][:,col]=latest;out['start'][:,col]=start;out['end'][:,col]=end

    for col,(j,i) in enumerate([(6,1),(3,1),(60,12),(37,13)]):
        inds=t[:,None]-np.arange(j,i-1,-1)[None,:]
        if (inds<0).any():raise ValueError('calendar preheat insufficient')
        pres=present[inds].all(axis=1);good=e_tr_ok[inds].all(axis=1)
        with np.errstate(invalid='ignore',divide='ignore'):
            raw=e_tr[t-i]/e_tr[t-j]-1
        finish(col,raw,pres,good,e_av[inds].max(axis=1),
               calendar.day_ns[ep[t-j]],calendar.day_ns[ep[t-i]],rights=True)
    mm=t-2
    amount=monthly_volume[mm]*e_cl[mm]
    with np.errstate(invalid='ignore',divide='ignore'):raw=np.log(amount)
    finish(4,raw,month_present[mm]&present[mm],month_volume_ok[mm]&e_cl_ok[mm],
           monthly_av[mm],calendar.day_ns[calendar.first[mm]],calendar.day_ns[ep[mm]],
           domain=(amount>0)&np.isfinite(amount))
    # Direct 22-point gathers avoid an observation-count rolling std crossing
    # genuine calendar gaps. They also avoid cancellation from cumulative sums.
    end_day=ep[t-1]
    ends=np.searchsorted(pos,end_day)
    idx=ends[:,None]-np.arange(21,-1,-1)[None,:]
    inside=(idx>=0)&(idx<len(pos));clipped=np.clip(idx,0,len(pos)-1)
    expected=end_day[:,None]-np.arange(21,-1,-1)[None,:]
    pres=inside&(pos[clipped]==expected)
    good=tr_ok[clipped].all(axis=1)
    pp=tr[clipped]
    with np.errstate(invalid='ignore',divide='ignore'):
        rr=pp[:,1:]/pp[:,:-1]-1
        raw=np.std(rr,axis=1,ddof=0)
    finish(5,raw,pres.all(axis=1),good,np.where(pres,avail[clipped],NAT).max(axis=1),
           calendar.day_ns[end_day-21],calendar.day_ns[end_day],rights=True)
    return out
