import session_review as sr
from unittest.mock import patch
from datetime import timedelta
with sr.r.shared(),sr.read_guard.capture():
    s,t,c=sr.read()
    p=sr.review(s,t,c)['plans']
    assert sum(v['state']=='plan_only' for v in p.values())==5
    x=p['short/2026-12-23']
    assert x['lock_utc']=='2026-12-24T18:00:01+00:00' and x['action']=='2026-12-28T09:30:00-05:00' and x['end']=='2026-12-29T09:30:00-05:00'
    assert p['short/2026-12-24']['lock_utc']=='2026-12-28T21:00:01+00:00'
    assert p['long/2026-12-31']=={'state':'calendar_incomplete'}
    for d in ('29','30','31'):assert p['short/2026-12-'+d]=={'state':'calendar_incomplete'}
    day='2026-12-24'
    a,b=c[day]
    cases=[(s|{k:True},t,c) for k in ('price_day_coverage_verified','signal_authorized','recurring_enabled','official_asof_guarantee')]
    cases.extend([(s,t|{k:''},c) for k in t])
    cases.extend([(s,t,c|{day:(a,b+timedelta(hours=3))}),(s,t,{k:v for k,v in c.items() if k!=day}),(s,t,c|{'2027-01-04':(a,b)})])
    for args in cases:
        try:sr.review(*args)
        except ValueError:pass
        else:raise AssertionError('unexpected calendar acceptance')
    read=sr.r.raw_file
    for suffix in ('session-scope.json','.bin','.gz'):
        def bad(root,path):
            return read(root,path)+(b'x' if path.endswith(suffix) else b'')
        with patch.object(sr.r,'raw_file',bad):
            try:sr.read()
            except ValueError:pass
            else:raise AssertionError('unexpected source acceptance')
    sr.read_guard.verify()
print('calendar only, 5 complete and 4 withheld, 12 faults, half-day and holiday verified')
