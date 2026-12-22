"""Bound the December 2026 cross-year plan by the official regular-session calendar, with no pricing input."""
from currentplan02 import *
from datetime import date,time
from copy import deepcopy
DIR=DATA/'calendar'
PIN='08e6dadb0d1c8a96d45bd5d3e2f508becbe4742f5f9fe81e98fe61254351a269'
ORIGINAL='6622281907580fcfb4b77ede3aa8b0c2759692d09e1bff86521a3f7ed4da049f'
def parse_schedule(plain):
    require('December 24, 2026 1:00 p.m.' in plain and 'December 25, 2026 Closed' in plain,'December exceptions')
    require('9:30 am Eastern Time Zone' in plain and '4:00 pm Eastern Time Zone' in plain,'regular hours')
    terms=re.findall(r'((?:January|February) \d{1,2}, 2027) (Closed|1:00 p\.m\.)',plain)
    require(terms==[('January 1, 2027','Closed'),('January 18, 2027','Closed'),('February 15, 2027','Closed')],'holiday schedule')
    excluded={datetime.strptime(d,'%B %d, %Y').date() for d,_ in terms}
    days={}
    day=date(2027,1,1)
    while day<=date(2027,2,1):
        if day.weekday()<5 and day not in excluded:
            days[str(day)]=(datetime.combine(day,time(9,30),tzinfo=NY),datetime.combine(day,time(16),tzinfo=NY))
        day+=timedelta(days=1)
    return days
def assess(cal,extension,prior):
    require(list(cal)[-1]=='2026-12-31' and len(extension)==20 and list(extension)==sorted(extension),'tail size')
    require(not any(d in cal for d in extension),'existing calendar overlap')
    for d,(a,b) in extension.items():
        require(d==str(a.date())==str(b.date()) and a.weekday()<5 and d not in ['2027-01-01','2027-01-18'] and
                a.time()==time(9,30) and b.time()==time(16) and a.utcoffset()==b.utcoffset()==timedelta(hours=-5),'invalid extension')
    days={**cal,**extension}
    idx=list(days)
    require(idx[-20]=='2027-01-04' and idx[-2:]==['2027-01-29','2027-02-01'],'tail edges')
    require('2026-12-25' not in days and days['2026-12-24'][1].time()==time(13),'prior half-day')
    require(set(prior)=={'short/'+d for d in list(cal)[-8:]}|{'long/2026-12-31'},'window set')
    out={}
    for key,ref in prior.items():
        lane,d=key.split('/')
        later=[t for t in idx if t>d]
        if lane=='long':
            ends={v[:7]:v for v in idx if v[:7]<d[:7]}
            prices=list(ends.values())[-12:]
            cutoff=days[d][1]
            opening=days[later[0]][0]
            expiration=days[next(v for v in later if v[:7]!=later[0][:7])][0]
        else:
            prices=[v for v in idx if v<=d][-11:]
            cutoff=days[later[0]][1]
            opening=days[later[1]][0]
            expiration=days[later[2]][0]
        lock=cutoff+timedelta(seconds=1)
        require(cutoff<lock<opening<expiration,'ordering')
        values=dict(observed=d,first=prices[0],last=prices[-1],cutoff=cutoff.isoformat(),
                lock_utc=lock.astimezone(timezone.utc).isoformat(),action=opening.isoformat(),end=expiration.isoformat(),state='plan_only')
        if ref['state']!='calendar_incomplete':require(ref==values,'prior clock mismatch')
        out[key]=dict(**values,planned_lock=lock.isoformat(),action_utc=opening.astimezone(timezone.utc).isoformat(),
           end_utc=expiration.astimezone(timezone.utc).isoformat(),cutoff_utc=cutoff.astimezone(timezone.utc).isoformat(),
           required_dates=prices,actual_signal_at=None,prior_gap=ref['state']=='calendar_incomplete')
    require(sum(t['prior_gap'] for t in out.values())==4,'reference gaps')
    return out
def review():
    storage()
    s=Sources()
    for k in ['yearend02.py','currentplan02.py','prepare.py','handoff.py']:s.code(k)
    sc=s.read(DATA/'session-scope.json',SCOPE_SHA)
    prior=s.read(MVP/'Framework/01-session-6622281907580fcf.json',ORIGINAL)
    require(prior['scope_sha256']==SCOPE_SHA and not prior['scheduled'] and not prior['authorized'],'prior scope')
    meta=s.read(DIR/(PIN+'.json'),PIN)
    require(meta['http_status']==200 and meta['source']==sc['official_schedule'] and et(meta['requested'])<et(meta['received']),'source')
    raw=s.pin(DIR/(meta['sha256']+'.bin'),meta['sha256']).read_bytes()
    require(len(raw)==meta['size'],'file size')
    plain=' '.join(html.unescape(re.sub(r'<[^>]*>',' ',raw.decode('utf-8'))).split())
    extension=parse_schedule(plain)
    calendar={}
    with gzip.open(s.pin(CALENDAR,prior['calendar_sha256']),'rt',encoding='utf-8-sig') as fp:
        for row in csv.DictReader(fp):
            d=row['session_date']
            if d>='2025-01-01':
                require(d not in calendar,'duplicate day')
                calendar[d]=(et(row['open']),et(row['close']))
    result=assess(calendar,extension,prior['plans'])
    tests=[]
    def failure(k,fn):
        try:fn()
        except (ValueError,KeyError):tests.append(k)
        else:raise AssertionError(k)
    for term in ['January 1, 2027','January 18, 2027','December 24, 2026','December 25, 2026','9:30 am','4:00 pm']:
        failure('remove '+term,lambda:parse_schedule(plain.replace(term,'-')))
    for d in extension:
        wrong=extension.copy()
        a,b=wrong[d]
        wrong[d]=(a+timedelta(hours=1),b)
        failure('wrong open '+d,lambda:assess(calendar,wrong,prior['plans']))
        wrong.pop(d)
        failure('no day '+d,lambda:assess(calendar,wrong,prior['plans']))
    return dict(schema='02-yearend-regular/1',inputs=s.pins,as_received=meta['received'],calendar_source=meta['source'],
        range='regular session supplement 2027-01-01 through 2027-02-01 inclusive',anchor=ORIGINAL,
        extra_sessions={d:{'open':a.isoformat(),'close':b.isoformat()} for d,(a,b) in extension.items()},
        plans=result,controls=tests,prices_read=False,returns_read=False,authorized=False,scheduled=False,
        qualification='plan_only; separate from the frozen 1971-2026 calendar. Early or emergency changes require fresh confirmation.',
        extended_hours_in_vendor_day_unverified=True)
if __name__=='__main__':
    doc=review()
    verify_sources(doc['inputs'])
    target=DATA/'session-extension.json'
    with locked(MVP,True):
        if not target.exists():put(target,encode(doc))
        require(encode(doc)==target.read_bytes(),'extension drift')
    print(digest(target),len(doc['controls']),[(k,r['action'],r['end']) for k,r in doc['plans'].items() if r['prior_gap']])
