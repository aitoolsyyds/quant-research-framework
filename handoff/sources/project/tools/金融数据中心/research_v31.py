"""V3.1 research policy and immutable task registry, separate from the production database."""
import bisect
from datetime import datetime, timezone
from pathlib import Path
import json
import sqlite3
import sys
from zoneinfo import ZoneInfo
from contextlib import closing

from research_v3 import (M, PLAN, GP, MOM, ROC, NATR, TASKS as OLD, check, clock, guard,
                         read, sha, workflow, write, external_output_lock)

HERE=Path(__file__)
MANUAL=HERE.with_name('V3.1执行手册.md')
BATCH=HERE.parent.parent/'历史因子批次/V3.1批次执行手册.md'
TASKS=M/'V3.1任务.json'
DB=M/'V3.1任务.sqlite3'
NY=ZoneInfo('America/New_York')
DELAYS=(2,5,10)
WARN={MOM:90,GP:80,'equal_weight':80,ROC:98,NATR:90}
GATES=['数据正确性','计算正确性','选股正确性','方法有效性','成本后应用价值']
STEPS=[
    ('规则与入口核对',[]),('已有数据分级',['01']),('首批输入复核',['02']),
    ('独立收益标签',['02']),('历史全池和五榜',['03']),('预测能力验证',['04','05']),
    ('当期长短线观察',['02']),('成本与实际应用',['06']),('按增量价值决定扩展',['06','08']),
    ('框架只读联验',['07'])]


def after_sessions(public_day, closes, delay):
    """closes must come from the complete exchange session calendar including early closes."""
    check(delay in DELAYS and type(delay) is int,'scenario')
    dates=[clock(x).astimezone(NY).date().isoformat() for x in closes]
    check(dates==sorted(set(dates)) and dates and dates[0]<=public_day,'incomplete calendar')
    check(datetime.strptime(public_day,'%Y-%m-%d').date().isoformat()==public_day,'day')
    i=bisect.bisect_right(dates,public_day)+delay-1
    return closes[i] if i<len(closes) else None


def grade(*, cutoff, verified, error=False, actual=None, public_day=None, public_time=None,
          calibrated=False, frozen=False, closes=(), delay=None):
    """verified covers identity, original version, units, licensing and all required source evidence."""
    cut=clock(cutoff)
    if error is True:
        return 'D'
    if verified is not True or error is not False:
        return 'C'
    if public_time is not None:
        pub=clock(public_time)
        day=pub.astimezone(NY).date().isoformat()
        if pub>cut or (public_day is not None and public_day!=day):
            return 'C'
        public_day=day
    if actual is not None:
        arrival=clock(actual)
        if arrival>cut or (public_time is not None and arrival<pub):
            return 'C'
        if public_day and arrival.astimezone(NY).date().isoformat()<public_day:
            return 'C'
        return 'A'
    if not public_day or calibrated is not True or frozen is not True or delay is None:
        return 'C'
    assumed=after_sessions(public_day,closes,delay)
    return 'B' if assumed and clock(assumed)<=cut else 'C'


def usable(grades,*,current):
    check(type(current) is bool,'purpose')
    values=list(grades)
    return bool(values) and all(g in (('A',) if current else ('A','B')) for g in values)


def warning(factor,present,expected):
    check(type(present) is int and type(expected) is int and 0<=present<=expected and expected>0,'coverage')
    return 100*present < WARN[factor]*expected


def research_scopes(grades,*,current):
    """Missing risk never changes membership. Keep unscored IDs in the calling census."""
    singles={f:{sid for sid,row in grades.items() if usable([row.get(f)],current=current)}
             for f in (MOM,GP,ROC)}
    singles['long_common']=singles[MOM]&singles[GP]
    return singles


def config():
    guard(M)
    guard(PLAN)
    check(sha(OLD)=='760633bb9140c8f443a141a1d598f9d65ed13b14093450cd988074bb432cad5e'
          and read(OLD)==workflow(),'V3.0 baseline')
    for src,dst in [(MANUAL,M),(BATCH,PLAN)]:
        check(sha(src)==sha(dst/src.name),src.name)
    check(sha(MANUAL) in Path('AGENTS.md').read_text(),'rules')
    old=read(OLD)
    return dict(version='V3.1',manual=sha(MANUAL),batch_manual=sha(BATCH),policy=sha(HERE),legacy=sha(OLD),
        exporter=sha(HERE.with_name('export_watch_v3.py')),calendar=sha(PLAN/'交易日.csv'),
        steps=[dict(id=f'{i:02}',name=name,requires=deps) for i,(name,deps) in enumerate(STEPS,1)],
        dependency_scope='partition_and_use',gates=GATES,delays=list(DELAYS),warnings=WARN,
        grades=dict(A='actual',B='calibrated_history_only',C='diagnostics',D='quarantine'),
        channel='research-watch-v3',current_grades=['A'],historical_grades=['A','B'],
        scopes=['standalone','common'],risk_only=NATR,labels='separate_locked',
        tasks=old['tasks'],on_demand=old['on_demand'],formal_execution=False,auto_expand=False)


def registry(init=False):
    cfg=config()
    if init and not TASKS.exists():
        write(TASKS,cfg)
    check(read(TASKS)==cfg,'V3.1 plan drift')
    guard(DB)
    expected=[(r['id'],r['name'],','.join(r['requires'])) for r in cfg['steps']]
    if init and not DB.exists():
        from tempfile import TemporaryDirectory
        with TemporaryDirectory(dir=M) as temp:
            new=Path(temp)/DB.name
            with closing(sqlite3.connect(new)) as db,db:
                db.execute('create table binding(version text primary key, digest text not null)')
                db.execute('insert into binding values (?,?)',('V3.1',sha(TASKS)))
                db.execute('create table steps(id text primary key, title text, dependencies text)')
                db.executemany('insert into steps values(?,?,?)',expected)
                db.execute('create table gates(id integer primary key, title text unique)')
                db.executemany('insert into gates(title) values(?)',[(g,) for g in GATES])
                db.execute("""create table evidence(step text references steps(id),scope text,stamp text,
                    status text,receipt text,digest text,primary key(step,scope,digest))""")
            guard(new)
            check(not DB.exists(),'concurrent registry')
            new.rename(DB)
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as db:
        check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and
              not db.execute('pragma foreign_key_check').fetchall(),'registry integrity')
        check(db.execute('select * from binding').fetchall()==[('V3.1',sha(TASKS))] and
              db.execute('select * from steps order by id').fetchall()==expected and
              [x[0] for x in db.execute('select title from gates order by id')]==GATES,'registry drift')
        receipts=db.execute('select step,scope,status,receipt,digest from evidence order by stamp').fetchall()
        for step,scope,status,p,h in receipts:
            check(Path(p).resolve().is_relative_to(M) and sha(Path(p))==h,'receipt drift')
    return dict(version='V3.1',steps=len(expected),gates=len(GATES),review=sum(len(t['review_batches'])
        for t in cfg['tasks']['input']),deferred=len(cfg['on_demand']),digest=sha(TASKS),
        evidence=[list(row[:3]) for row in receipts],formal_execution=False,auto_expand=False)


def register(step,scope,status,receipt):
    guard(DB)
    check(receipt.resolve().is_relative_to(M) and status in ('CONFIG_VERIFIED','PARTIAL','HELD','FAILED'),
          'evidence boundary')
    with external_output_lock(M/'V3.1.lock'):
        registry()
        with closing(sqlite3.connect(DB.as_uri()+'?mode=rw',uri=True)) as db,db:
            db.execute('pragma foreign_keys=on')
            db.execute('insert or ignore into evidence values(?,?,?,?,?,?)',
                (step,scope,datetime.now(timezone.utc).isoformat(),status,str(receipt),sha(receipt)))
        check([step,scope,status] in registry()['evidence'],'registration')


if __name__=='__main__':
    check(sys.argv[1:] in (['init'],['status']),'init or status')
    guard(M)
    with external_output_lock(M/'V3.1.lock'):
        print(json.dumps(registry(sys.argv[1]=='init'),ensure_ascii=False))
