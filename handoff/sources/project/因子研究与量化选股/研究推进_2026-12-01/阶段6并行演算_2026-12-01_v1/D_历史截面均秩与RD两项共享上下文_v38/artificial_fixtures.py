"""Entirely synthetic facts and calendars. No source input or saved factor output is opened."""
from copy import deepcopy
from datetime import date


def timestamp(year, month, day=3):
    return '%04d-%02d-%02dT21:00:00+00:00' % (year, month, day)


def fixture(kind='MR'):
    ids = ['ARTIFICIAL:'+str(j) for j in range(1, 7)]
    facts = {}
    for j, sid in enumerate(ids, 1):
        facts[sid] = []
        usd = 1
        for year in range(2008, 2022):
            i = year-2008
            if kind == 'MR':
                usd *= (j+1 if year % 2 == 0 else 8-j)
            else:
                b = 1 if j % 2 else 2
                usd = 2**(b*i*(i+1)//2)
            values = dict(revenue=100, rnd=100*(2**(i+j)-1), revenueusd=usd)
            cells = {f: dict(value=str(v), state='VALID', role=role,
                            unit='CURRENCY_AMOUNT', currency='USD', scale_power10=0)
                     for f, v, role in [(f, values[f], role) for f, role in
                        [('revenue', 'NATIVE_REVENUE'), ('rnd', 'NATIVE_RD_EXPENSE'), ('revenueusd', 'VENDOR_USD_REVENUE')]]}
            facts[sid].append(dict(security_id=sid, entity_id='ARTIFICIAL_ENTITY:'+str(j),
                dimension='ARY', reportperiod=str(year)+'-06-30', fiscalperiod=str(year)+'-FY',
                currency='USD', revision=0, known_at=timestamp(year, 8),
                assumed_available_at=timestamp(year, 8), filing_day=str(year)+'-08-02',
                actual_published_at=None, locator='ARTIFICIAL:row:'+str(j)+':'+str(year)+':v0', cells=cells))
    snapshots = []
    for year in range(2014, 2022):
        snapshots.append(dict(period_id=str(year)+'12', model_at=timestamp(year+1, 1),
            asof_at=timestamp(year+1, 1), pool=dict(complete=True, known_at=timestamp(year+1, 1), members=ids[:]),
            histories={sid: dict(complete=True, entity_id='ARTIFICIAL_ENTITY:'+sid.split(':')[1],
                                facts=deepcopy(facts[sid])) for sid in ids}))
    return dict(origin='ARTIFICIAL', synthetic=True, version='S08_SUPPLIED_ARTIFICIAL_HISTORICAL_COHORT_1',
        snapshots=snapshots, schedules=[dict(period_id=str(y)+'12', signal_available_at=timestamp(y+1, 1),
                                           output_members=ids[:]) for y in [2020, 2021]])
