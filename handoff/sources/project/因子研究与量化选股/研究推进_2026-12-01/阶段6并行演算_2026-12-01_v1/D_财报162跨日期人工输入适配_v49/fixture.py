"""Deterministic public artificial fiscal panel, no supplier data."""
from datetime import date, timedelta
from calendar import monthrange
import adapter as a

IDS = ('ARTIFICIAL:D49_A', 'ARTIFICIAL:D49_B')
PERIODS = (('202112','2022-01-04T21:00:00+00:00'),('202212','2023-01-04T21:00:00+00:00'))
CASH='JKP153:cash_at'
OP='JKP153:op_at'
GROSS='OSAP:2026.10:GPlag'
QGROSS='OSAP:2026.10:GPlag_q'
GROWTH='OSAP:2026.10:AssetGrowth'
def requests(periods=PERIODS, ids=IDS, sources=a.SOURCES):
    return [dict(source_id=f, security_id=sid, period_id=p, signal_at=signal)
            for p,signal in periods for sid in ids for f in sources]
def close(d):
    return d.isoformat()+'T21:00:00+00:00'
def next_session(d):
    d+=timedelta(days=1)
    while d.weekday()>=5:d+=timedelta(days=1)
    return d
def panel():
    out=dict(origin='ARTIFICIAL',accounting=a.ACCOUNTING.copy(), identities={},
        field_units={f:a.UNIT_FIELDS.copy() for f in a.FIELD_UNION}, reports=[], vintages=[], notices=[], sessions=[])
    d=date(2014,1,1)
    while d<=date(2026,12,31):
        if d.weekday()<5:out['sessions'].append([d.isoformat(),close(d)])
        d+=timedelta(days=1)
    for i,sid in enumerate(IDS):
        issuer='ARTIFICIAL:ISSUER_'+str(i)
        currency=('USD','CAD')[i]
        out['identities'][sid]=dict(issuer_id=issuer,currency=currency,
             entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE',complete_report_catalog=True)
        for year in range(2015,2023):
            for dim,mon in [('ARY',12),('ARQ',3),('ARQ',6),('ARQ',9),('ARQ',12)]:
                day=date(year,mon,monthrange(year,mon)[1]);rp=day.isoformat()
                if i==1 and dim=='ARQ' and rp=='2022-03-31':continue # proven absence of one distinct fiscal quarter
                filing=day+timedelta(days=50);at=close(next_session(filing))
                fp=f'{year}-FY'if dim=='ARY'else f'{year}-Q{mon//3}'
                stem=f'{sid}:{dim}:{rp}'
                out['reports'].append(dict(security_id=sid,dimension=dim,reportperiod=rp,
                                    fiscalperiod=fp,known_at=close(filing),locator=stem))
                assets=100+(year-2015)*9+mon+10*i
                vals=dict(assets=assets,cashneq=12+2*i+year-2015+mon,ebitda=8+mon+3*i,
                          revenue=80+mon+4*i,cor=35+mon,opex=14+2*i,intexp=3,ebt=20,taxexp=4)
                for f in a.FIELD_UNION:
                    value=str(vals.get(f,1+(year-2015)+(mon//3)+i))
                    quality='VALID'
                    if f=='rnd':value=None;quality='SOURCE_MISSING'
                    if i==1 and f in ('cashneq','rnd') and rp=='2021-06-30' and dim=='ARQ':
                        value=None;quality='HELD_UNKNOWN'
                    out['vintages'].append(dict(security_id=sid,issuer_id=issuer,currency=currency,
                     dimension=dim,reportperiod=rp,fiscalperiod=fp,field=f,
                     filing_day=filing.isoformat(),available_at=at,known_at=close(filing),
                     quality=quality,value=value,locator=stem+':'+f+':base',
                     actual_published_at=None,actual_available_at=None))
    return out

def cell(doc, sid, dim, rp, field):
    return next(x for x in doc['vintages'] if
        (x['security_id'],x['dimension'],x['reportperiod'],x['field'])==(sid,dim,rp,field))
def revise(doc, original, filing, suffix, quality, value, *, unclocked=False):
    day=date.fromisoformat(filing)
    new=dict(original,filing_day=filing,known_at=close(day),
            available_at=None if unclocked else close(next_session(day)),
            locator=original['locator']+':'+suffix,quality=quality,value=value)
    doc['vintages'].append(new)
    return new
