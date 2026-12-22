"""Calendar-only boundary checks. No reads of returns or current quotes."""
from unittest.mock import patch
import json
from pathlib import Path
import portal,decision_clock as dc,clocks,read_guard,receipt as r,journal,versions
from datetime import timedelta
journal.check()
with r.shared(),read_guard.capture():
    cal=dc.current_windows.calendar()
    cases={}
    def test(line,stamp,day,phase='before_open'):
        time=clocks.local(stamp)
        prior=dict(state='not_issued',as_of='2026-12-22T03:27:10Z',observed='2026-11-30' if line=='long' else '2026-12-18')
        out=dc.plan(line,time,cal,prior)
        assert out['signal'] is out['candidate_count'] is None and not out['current']
        if day:
            assert out['observed']==day and out['phase']==phase
            assert out['required']==(12 if line=='long' else 11)
            assert all(clocks.local(t)==clocks.local(out['utc'][k]) for k,t in out['local'].items())
            if time>=clocks.local(prior['as_of']):
                assert out['receipt_relation']==('same_period' if day==prior['observed'] else 'older_period')
        else:assert out==dc.unknown()
        cases[line+' '+stamp]=out
        return out
    test('short','2026-12-22T14:29:59Z','2026-12-18')
    test('short','2026-12-22T14:30:00Z','2026-12-18','missed_open')
    test('short','2026-12-22T21:00:00Z','2026-12-18','missed_open')
    test('short','2026-12-22T21:00:01Z','2026-12-21')
    test('short','2026-12-24T18:00:00Z','2026-12-22','missed_open')
    half=test('short','2026-12-24T18:00:01Z','2026-12-23')
    assert half['utc']['action']=='2026-12-28T14:30:00+00:00'
    test('long','2026-12-31T21:00:00Z','2026-11-30','missed_open')
    year=test('long','2026-12-31T21:00:01Z','2026-12-31')
    assert year['local']['action'].startswith('2027-01-04') and year['local']['end'].startswith('2027-02-01')
    test('short','2026-12-31T21:00:01Z','2026-12-30')
    test('long','2027-01-04T14:30:00Z','2026-12-31','missed_open')
    for line in ('long','short'):
        test(line,'2027-01-29T21:00:01Z',None)
        test(line,'2027-02-10T19:00:00Z',None)
        test(line,'2025-01-02T10:00:00Z',None)
    with patch.object(dc.current_windows,'calendar',side_effect=OSError):
        assert all(x==dc.unknown() for x in dc.read('2026-12-22T04:00:00Z',{}).values())
    read_guard.verify()
x=portal.reader.refresh()
y=portal.public_history()
entry=next(e for e in y if e['task']==x['task'] and e['checked']==x['checked'])
assert entry['integrity']=='verified' and entry['audit']['calendar_plan']==x['calendar_plan']
assert x['calendar_plan']==dc.read(x['calendar_checked'],x['freshness'])
assert all(not v['current'] and v['candidate_count'] is None for v in x['calendar_plan'].values())
raw=versions.encode(dict(cases=cases,checked=x['calendar_checked'],plan=x['calendar_plan'],task=x['task'],version=x['version_key'],code=x['code']))
dest=Path('01-calendar-plan-'+r.sha(raw)[:16]+'.json')
with dest.open('xb') as stream:stream.write(raw)
assert dest.read_bytes()==raw
print(dest,len(cases),'open, one-second lock, half-day, holiday, month end, gaps and real manual readback',x['task'])
