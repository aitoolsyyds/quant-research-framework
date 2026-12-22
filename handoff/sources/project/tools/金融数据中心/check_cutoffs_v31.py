"""Independent calendar boundary fixtures and adversarial receipt selection tests."""
from pathlib import Path
import asof_watch_v31 as clock
from asof_watch_v31 import Sessions, Version, capture_version, select_version, utc
from study_v31 import PINS, study, check, sha
from research_gp_clock import CAL

PINS.update({CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
             Path(clock.__file__):sha(Path(clock.__file__))})


def prepare(db):
    rows=[]
    def expect(case,actual,want):
        check(actual==want,case+' '+str(actual))
        rows.append((case,str(actual),str(want)))
    def reject(case,operation,msg):
        try:
            operation()
        except ValueError as ex:
            expect(case,str(ex),msg)
        else:
            raise AssertionError(case)
    cal=Sessions(CAL,PINS[CAL])
    tests=[
        ('2026-11-27T18:00:00Z','2026-10-30','2026-11-24','2026-11-25'),
        ('2026-11-27T18:00:01Z','2026-10-30','2026-11-25','2026-11-27'),
        ('2026-11-30T21:00:00Z','2026-10-30','2026-11-25','2026-11-27'),
        ('2026-11-30T21:00:01Z','2026-11-30','2026-11-27','2026-11-30'),
        ('2026-12-16T21:00:00Z','2026-11-30','2026-12-14','2026-12-15'),
        ('2026-12-16T21:00:01Z','2026-11-30','2026-12-15','2026-12-16'),
        ('2026-12-17T08:00:01+11:00','2026-11-30','2026-12-15','2026-12-16')]
    for ts,*signals in tests:
        p=cal.plan(ts)
        expect(ts,[p[k]['signal'] for k in ('long','short','pending')],signals)
    expect('roc dates',p['short']['days'],['2026-12-'+d for d in '01 02 03 04 07 08 09 10 11 14 15'.split()])
    expect('monthly dates',p['long']['days'],['2025-11-28','2025-12-31']+['2026-'+d for d in
        '01-30 02-27 03-31 04-30 05-29 06-30 07-31 08-31 09-30 10-30'.split()])
    reject('calendar digest',lambda:Sessions(CAL,'0'*64),'calendar drift')
    reject('missing timezone',lambda:cal.plan('2026-12-16T21:00:01'),'timezone required')
    reject('no next session',lambda:cal.plan('2026-12-31T21:00:01Z'),'unbounded next decision')
    kind,day,cut='fixture',p['short']['signal'],p['short']['cut']
    def v(s,digest='a',path='z'):
        return Version(kind,day,utc('2026-12-16T21:00:'+s+'Z'),digest*64,path)
    def select(*versions):
        return select_version(versions,kind,day,cut)
    old,on,late=v('00'),v('01','b'),v('01.000001','c')
    expect('late only',select(late),('LATE',None))
    expect('late revision',select(late,old),('RECEIVED',old))
    expect('exact cutoff',select(late,on,old),('RECEIVED',on))
    expect('same time conflict',select(old,on,v('01','c')),('CONFLICT',None))
    alias=v('01','b','a')
    expect('equal copies',select(on,alias),('RECEIVED',alias))
    expect('wrong day or kind',select(Version(kind,'2026-12-14',cut,'a'*64,'x'),
        Version('other',day,cut,'b'*64,'z')),('MISSING',None))
    raw=Path(clock.__file__)
    meta=dict(sha256=sha(raw),requested=old.received,received=cut)
    expect('hash bound',capture_version(raw,meta,kind,day).received,cut)
    reject('damaged bytes',lambda:capture_version(raw,dict(meta,sha256='0'*64),kind,day),'source bytes')
    reject('negative delay',lambda:capture_version(raw,dict(meta,requested=late.received),kind,day),'capture order')
    db.execute("create temp table fixtures(test varchar primary key,actual varchar,expected varchar)")
    db.executemany('insert into fixtures values (?,?,?)',rows)
    return dict(passed=len(rows),synthetic=True),[('时点反例','fixtures','test')]


if __name__=='__main__':
    study(__file__,'出榜时点边界与迟到反例','固定日历配合人工日期、合成收件记录，仅验证程序边界。',prepare,'07')
