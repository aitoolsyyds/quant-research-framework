"""Isolated V3.1 calendar-only label design. No access to quotes, scores or outcome values."""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,gzip
from center import M,check,guard,read,write,sha,external_output_lock
from research_v31 import registry, register,TASKS
from research_gp_clock import CAL
from normalize import connect
from research_gp_packages import persist

SCRIPT=Path(__file__)
PLAN='cc856919aa74a2a7e04e81e9bab47585c823420e7c57d6d551ed9d906e274f49'
DIGEST='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
NY=ZoneInfo('America/New_York')
SCOPE='只登记候选观察窗口，不开封收益。按信号与端点分段。月频次月第一个开盘至再过N个月首个开盘，日频从决策后首个开盘到第N个后续开盘。2024起只回顾。日历不代替实际可交易证据。'


def dates():
    with gzip.open(CAL,'rt') as f:
        sessions=[(r['session_date'],datetime.fromisoformat(r['open']),datetime.fromisoformat(r['close']))
                  for r in csv.DictReader(f) if r['session_date']>='2015-01-01']
    days=[s[0] for s in sessions]
    check(days==sorted(set(days)) and all(
        b.utcoffset() is not None and c.utcoffset() is not None and
        d==str(b.astimezone(NY).date())==str(c.astimezone(NY).date())
        and b<c and (not i or b>sessions[i-1][2]+timedelta(seconds=1)) for i,(d,b,c) in enumerate(sessions)),'session order')
    first={}
    for i,day in enumerate(days):
        yr,mo=map(int,day[:7].split('-'))
        first.setdefault(yr*12+mo,i)
    rows=[]
    for i,(d,op,cl) in enumerate(sessions):
        if d>'2025-12-31':
            break
        cohort='development' if d<'2021' else 'comparison' if d<'2024' else 'retrospective'
        boundary={'development':'2021','comparison':'2024','retrospective':'2026'}[cohort]
        for freq,hs in [('long',(1,3,6,12)),('short',(1,5,10,20))]:
            if freq=='long' and days[i+1][:7]==d[:7]:
                continue
            j=i+(freq=='short')
            cut=sessions[j][2]+timedelta(seconds=1)
            entry=sessions[j+1][1]
            check(entry>cut>cl,'clock')
            yr,mo=map(int,days[j+1][:7].split('-'))
            for h in hs:
                k=first.get(yr*12+mo+h) if freq=='long' else j+1+h
                end=sessions[k][1] if k is not None and k<len(days) else None
                check(end is None or end>entry,'horizon')
                why=('NO_CALENDAR' if end is None else 'CROSS_BOUNDARY' if days[k]>=boundary else
                     'RETROSPECTIVE_ONLY' if cohort=='retrospective' else 'IN_PERIOD')
                rows.append((freq,d,h,cohort,cut,entry,end,why,False))
    return rows


def verify(db):
    q=db.execute
    q("""create temp table calendar0 as select session_date::date d,"open"::timestamptz op,
       "close"::timestamptz cl,row_number() over(order by session_date) as idx,
       lead(session_date::date) over(order by session_date) nxt from read_csv(?,header=true,all_varchar=true)""",[str(CAL)])
    q("""create temp table alternate as with plans as (
        select a.d signal_day, 'long' freq, a.cl + interval 1 second cutoff,b.op entry,h.n horizon,
            date_trunc('month',b.d)+h.n*interval 1 month out_month,null::bigint out_idx
        from calendar0 a join calendar0 b on a.nxt=b.d cross join (values (1),(3),(6),(12)) h(n)
        where month(a.d)<>month(a.nxt) and year(a.d) between 2015 and 2025
        union all select a.d,'short',b.cl+interval 1 second,c.op,h.n,null,c.idx+h.n
        from calendar0 a join calendar0 b on a.nxt=b.d join calendar0 c on b.nxt=c.d
        cross join (values (1),(5),(10),(20)) h(n) where year(a.d) between 2015 and 2025),
        month_opens as (select date_trunc('month',d) m,min(op) op from calendar0 group by 1)
        select p.freq,p.signal_day,p.horizon,p.cutoff,p.entry,coalesce(m.op,d.op) endpoint
        from plans p left join month_opens m on m.m=p.out_month left join calendar0 d on d.idx=p.out_idx""")
    check(q("""select count(*),countif(a.cutoff is distinct from b.cutoff or a.entry is distinct from b.entry
           or a.endpoint is distinct from b.endpoint or a.opened or
           a.reason<>case when b.endpoint is null then 'NO_CALENDAR'
            when b.endpoint>=timestamptz '2026-01-01 00:00:00+00' then 'CROSS_BOUNDARY'
            when b.signal_day>=date '2024-01-01' then 'RETROSPECTIVE_ONLY'
            when b.endpoint>=timestamptz '2024-01-01 00:00:00+00' then 'CROSS_BOUNDARY'
            when b.signal_day<date '2021-01-01' and b.endpoint>=timestamptz '2021-01-01 00:00:00+00' then 'CROSS_BOUNDARY'
            else 'IN_PERIOD' end)
        from layout a full join alternate b using(freq,signal_day,horizon)""").fetchone()==(11592,0),'independent dates')
    check(q("""select count(distinct signal_day) filter(where freq='long'),
        count(distinct signal_day) filter(where freq='short'),countif(opened) from layout""").fetchone()==(132,2766,0),'scope')
    return [list(x) for x in q("""select freq,horizon,count(*),countif(reason='IN_PERIOD'),
        countif(reason='CROSS_BOUNDARY'),countif(reason='RETROSPECTIVE_ONLY'),countif(reason='NO_CALENDAR')
        from layout group by all order by 1,2""").fetchall()]


def run():
    base=M/'V3.1独立收益标签'
    guard(base,2<<30)
    check(sha(CAL)==DIGEST and registry()['digest']==PLAN,'plan')
    out=base/sha(SCRIPT)[:16]
    report=out/'八种期限观察日历.json'
    base.mkdir(exist_ok=True)
    with external_output_lock(M/'V3.1标签.lock'),connect() as db,TemporaryDirectory(dir=base) as tmp:
        db.execute("set timezone='UTC'")
        db.execute("""create temp table layout(freq varchar,signal_day date,horizon int,cohort varchar,
            cutoff timestamptz,entry timestamptz,endpoint timestamptz,reason varchar,opened boolean,
            primary key(freq,signal_day,horizon))""")
        db.executemany('insert into layout values (?,?,?,?,?,?,?,?,?)',dates())
        counts=verify(db)
        meta=dict(script=sha(SCRIPT),scope=SCOPE,step='04',pins={str(CAL):DIGEST,str(TASKS):PLAN},formal=False,
            returns_read=False,applied=0,labels_released=0,columns=['line','horizon','n','in_period','cross','retrospective','unbounded'],counts=counts)
        if not out.exists():
            files=persist(db,Path(tmp),[('观察起止时间','layout','freq,signal_day,horizon')])
            write(Path(tmp)/report.name,dict(meta,files=files))
            guard(out)
            Path(tmp).rename(out)
        doc=read(report)
        p=out/'观察起止时间.parquet'
        check(doc==dict(meta,files={p.name:sha(p)}),'receipt')
        db.read_parquet(str(p)).create_view('reopened')
        for left,right in [('reopened','layout'),('layout','reopened')]:
            check(not db.execute(f'select * from {left} except all select * from {right} limit 1').fetchall(),'calendar output')
    register('04','八种期限观察日历','PARTIAL',report)
    print(report,sha(report),counts)


if __name__=='__main__':
    run()
