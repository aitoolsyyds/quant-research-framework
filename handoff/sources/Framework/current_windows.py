"""Reconcile planned coverage at 02 capture time. Never read price rows or infer signals."""
from datetime import timezone,timedelta
import receipt as r, coverage02, clocks, session_review, extension_review, gap_review, freshness
from clocks import local
EXPECTED='c97ed710c73952b8aacbd92b8bd8f4bffd985bd3dfdc76b31d0ffb8c3fbb8c6a'
BASE='Data/assessment/current-21c52614a50fa1fb3e0c/'
def require(ok):
    if not ok:raise ValueError('current window')
def calendar():
    _,_,cal=session_review.read()
    ext=r.parse(gap_review.checked('Data/session-extension.json',extension_review.PIN))
    proof=extension_review.review()
    require(proof['calendar_only'] and proof['checked']==9 and not proof['signals'])
    for day,value in ext['extra_sessions'].items():
        require(day not in cal)
        cal[day]=(local(value['open']),local(value['close']))
    return cal

def timestamps(fresh,cache):
    p=r.parse(gap_review.checked(freshness.PATH,freshness.ENTRY))
    require(p['sha256']==fresh['sha256'])
    m=r.parse(gap_review.checked('Data/current_check/'+p['manifest'],p['sha256']))
    stamps={}
    for name,pin in m['sources'].items():
        if not name.endswith('.csv.json'):continue
        path,_=coverage02.source(name,pin,cache)
        record=r.parse(path.read_bytes())
        day=record['asset']
        require(day not in stamps and name.endswith(day+'.csv.json'))
        stamps[day]=local(record['received'])
    require(len(stamps)==11 and max(stamps)==fresh['last'])
    return stamps

def verify(line,q,fresh,cal,stamps):
    require(q['assessment']=='not_issued' and q['lane']==line and q['scope']=='current'
            and q['freshness']==fresh['sha256'] and q['candidate_count'] is q['actual_signal_at'] is None
            and all(v is False for v in q['permissions'].values()))
    v=q['observations']
    require(v['as_of']==fresh['captured']==q['receipt_as_of'] and v['directory_created']==fresh['created'])
    asof=local(v['as_of'])
    require(all(cal[d][1]<=t<=asof for d,t in stamps.items()))
    days=list(cal)
    locked=[d for d in days if cal[d][1]+timedelta(seconds=1)<=asof]
    ends=list({d[:7]:d for d in days}.values())
    obs=max(d for d in ends if d in locked) if line=='long' else locked[-2]
    plan=clocks.window(line,obs,cal)
    required=list(clocks.inputs(dict(line=line,**plan),cal))
    times=dict(cutoff=plan['cutoff'],planned_lock=plan['signal'],action=plan['action'],deadline=plan['end'])
    utc={k:local(t).astimezone(timezone.utc).isoformat() for k,t in times.items()}
    require(v['local']==times and v['utc']==utc and v['observation']==obs and v['sessions']==required)
    cut=local(plan['cutoff'])
    present=[d for d in required if d in stamps]
    timely=[d for d in present if stamps[d]<=cut]
    absent=[d for d in required if d not in stamps]
    late=[d for d in present if d not in timely]
    require(v['daily_receipt_dates_only']==present and v['received_by_cutoff_in_11_day_receipt']==timely
            and v['absent_from_11_day_receipt']==absent and v['validated_signal_time'] is None)
    require(v['directory_after_cutoff'] is True and local(fresh['created'])>cut and
            v['before_first_open']==(asof<local(plan['action'])) and not v['latest_directory_proves_qualification'])
    require(all(x in q['missing'] for x in ('no_signal_rights','no_timely_security_universe',
        'unproven_first_public_and_first_receipt','action_history_and_exit_rights_unverified','risk_asof_not_available')))
    return dict(state='not_issued',observed=obs,as_of=v['as_of'],plan=times,utc=utc,
                timely=len(timely),required=len(required),absent=absent,late=late,
                action_missed=asof>=local(times['action']),actual_signal=None,candidate_count=None,current=False)

def read(personal,fresh,cache):
    missing=dict(state='unavailable',actual_signal=None,candidate_count=None,current=False)
    out={k:dict(missing) for k in ('long','short')}
    if personal.get('state')!='reconciled' or fresh.get('state')!='historical_receipt':return out
    errors=(KeyError,TypeError,ValueError,OSError,AttributeError,IndexError,OverflowError)
    try:
        m=r.parse(gap_review.checked(BASE+'manifest.json',EXPECTED))
        require(m['allowed_uses']==['local_gap_review'] and m['status']=='not_issued' and not any(m['permission'].values()))
        for name,pin in m['inputs'].items():coverage02.source(name,pin,cache)
        cal=calendar()
        stamps=timestamps(fresh,cache)
    except errors:return out
    for line in out:
        try:
            name=line+'.json'
            q=r.parse(gap_review.checked(BASE+name,m['files'][name]))
            out[line]=verify(line,q,fresh,cal,stamps)
        except errors:continue
    return out
