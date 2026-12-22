"""Cross-check ranked denominators and every missing and zero-volume observation, no return access."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,sha,guard,write,read,external_output_lock
from trial_v32 import csvfile,record,task_check
from normalize import connect
from comparison_scope_v321 import CAL,OUT as SOURCE,REPORT as BOUND,BASE,a
from research_gp_packages import persist

HERE=Path(__file__).resolve()
OUT=SOURCE/('复验-'+sha(HERE)[:12])
REPORT=OUT/'分母与端点复验.json'
EXPECTED='2c22f8ca693687bf604d135742bfe99aed6b03fb6df488175aa3fb72da499b1c'


def validate(db):
    task_check()
    check(sha(BOUND)==EXPECTED,'version')
    proof=read(BOUND)
    check(not proof['returns_read'] and not proof['authority_to_open'] and not proof['formal'],'sealed')
    for k,h in proof['inputs'].items():check(sha(Path(k))==h,'input')
    check(sha(a.CASE)==proof['inputs'][str(a.CASE)],'earlier audit')
    raw=a.CASE.parent/'逐股缺口.parquet'
    check(sha(raw)==read(a.CASE)['files'][raw.name],'raw gaps')
    db.read_parquet(str(raw)).create_view('original')
    calendar=CAL.parent/'观察起止时间.parquet'
    check(sha(calendar)==read(CAL)['files'][calendar.name],'calendar')
    db.read_parquet(str(calendar)).create_view('calendar')
    q=db.execute
    q("set timezone='America/New_York'")
    locations=[]
    for y,h in sorted(proof['parts'].items()):
        m=SOURCE/y/'回执.json'
        check(sha(m)==h,'part')
        info=read(m)
        check(all(sha(Path(k))==v for k,v in info['pins'].items()) and
              all(sha(m.parent/k)==v for k,v in info['files'].items()),'data')
        locations.append(str(m.parent/'同池对照.parquet'))
        for alias,p in [('mo',BASE/y/'月末诊断.parquet'),('dy',BASE/y/'每日诊断.parquet'),
                        ('points',a.OUT/y/'日期证据.parquet'),('stored',m.parent/'未齐窗口.parquet')]:
            check(str(p) in info['pins'] or p.name in info['files'],'bound')
            db.read_parquet(str(p)).create_view(alias,replace=True)
        q("""create or replace temp table ranked as
              select d::date signal_day, freq, replace(sid,'SHARADAR:','')::int sid,
                     ticker_hint, cm_pos p1,cg_pos p2,eq_pos p3 from mo
                     where mom_gap is null and gp_gap is null
              union all select d::date,freq,replace(sid,'SHARADAR:','')::int,ticker_hint,up_pos,down_pos,null
                     from dy where roc_gap is null""")
        q("""create or replace temp table recovered as select freq,signal_day,horizon,sid,
            start_d,stop_d,entry_key,exit_key,p1,p2,p3 from original join ranked using(freq,signal_day,sid)""")
        cols='freq,signal_day,horizon,sid,start_d,stop_d,entry_key,exit_key,p1,p2,p3'
        for l,r in [('stored','recovered'),('recovered','stored')]:
            check(not q(f'select {cols} from {l} except all select {cols} from {r} limit 1').fetchall(),'gap keys')
        q("""create or replace temp table sparse as with zeros as
             (select sid,d,cmp from points where primary_zero and state='ONE_KEY'),
             endpoint as
             (select freq,signal_day,horizon,reason,entry::date d,'进入' side0 from calendar
              union all select freq,signal_day,horizon,reason,endpoint::date,'退出' from calendar)
             select e.*,z.sid,z.cmp,r.ticker_hint,r.p1,r.p2,r.p3
             from zeros z join endpoint e using(d) join ranked r using(freq,signal_day,sid)""")
        db.read_parquet(locations[-1]).create_view('audit',replace=True)
        for branch,idx in [('cm',1),('cg',2),('eq',3),('up',1),('down',2)]:
            freq='long' if branch in ('cm','cg','eq') else 'short'
            check(not q(f"""with z as (select signal_day,horizon,count(distinct sid) n,
                    count(distinct sid) filter(where p{idx}<=20) s from sparse where freq='{freq}' group by all),
                g as (select signal_day,horizon,count(*) m,countif(p{idx}<=20) ms from recovered
                     where freq='{freq}' group by all),
                f as (select signal_day,count(*) k from ranked where freq='{freq}' group by all)
                select 1 from audit left join z using(signal_day,horizon) left join g using(signal_day,horizon)
                left join f using(signal_day) where branch='{branch}' and
                (coalesce(n,0)<>zero_volume or coalesce(s,0)<>top_zero_volume or coalesce(m,0)<>missing
                  or coalesce(ms,0)<>top_missing or coalesce(k,0)<>scored) limit 1""").fetchall(),'counts '+branch)
        if len(locations)==1:q('create temp table events as select * from sparse')
        else:q('insert into events select * from sparse')
        print(y,flush=True)
    db.read_parquet(locations).create_view('audit_all')
    check(q('select count(*) from original').fetchall()==[(140600,)],'original')
    q("""create temp view core as select *,coalesce(p1<=20 or p2<=20 or p3<=20,false) top20
          from events where reason='IN_PERIOD' and horizon=1""")
    q("""create temp table queue as select sid,d,string_agg(distinct ticker_hint,',' order by ticker_hint) hints,
          countif(side0='进入') as entries,countif(side0='退出') as exits,
          countif(top20) as impacted,min(signal_day) earliest,max(signal_day) latest
          from core group by sid,d""")
    q("""create temp view totals as select freq,count(*),count(distinct (signal_day,sid)),
         count(distinct (sid,d)),count(distinct sid),countif(top20),count(distinct (sid,d)) filter(where top20),
         countif(side0='进入'),countif(side0='退出') from core group by freq order by freq""")
    return q('select * from totals').fetchall(),q('select count(*),count(distinct sid),countif(impacted>0) from queue').fetchall()[0]


def run():
    guard(OUT,3<<30)
    with connect() as db,TemporaryDirectory(dir=SOURCE) as td:
        totals,unique=validate(db)
        tmp=Path(td)/'out'
        tmp.mkdir()
        files=persist(db,tmp,[('零量端点引用','events','freq,signal_day,horizon,sid,side0')])
        for name,header,query in [
          ('主期限零量去重','永久编号 端点日 代码线索 进入引用 退出引用 涉及前20的引用 首观察日 末观察日',
           'select * from queue order by impacted desc,entries+exits desc,d,sid'),
          ('零量影响','频率 端点引用 证券窗口 去重证券日 证券数 前20端点引用 前20去重证券日 进入引用 退出引用','select * from totals')]:
            file=tmp/(name+'.csv')
            csvfile(file,[header.split()]+db.execute(query).fetchall())
            files[file.name]=sha(file)
        proof=dict(input=EXPECTED,script=sha(HERE),files=files,totals=[list(r) for r in totals],
                   unique=list(unique),grade='C',returns_read=False,formal=False,
                   scope='V3.1旧缺口逐键匹配，同池只按信号时缺口重建。主期限只含开发及比较段内完整周期。零量待核，不补价或自动认定停牌。前20按任一同池分支计一次。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in files.items()),'verified')
        record('04',REPORT)
        print(REPORT,sha(REPORT),totals,unique)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
