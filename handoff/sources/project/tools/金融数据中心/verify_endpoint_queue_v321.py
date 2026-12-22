"""Trace primary missing endpoints to D007 events without reading prices or settlement amounts."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,read,sha,guard,write,external_output_lock
from normalize import connect
from trial_v32 import record,task_check,bind,csvfile
from endpoint_queue_v321 import REPORT,ROOT,CLOCK
from label_evidence_v32 import EVENTS,TICK
CODE=Path(__file__).resolve()
OUT=ROOT/('主期事件-'+sha(CODE)[:12])
AUDIT=OUT/'独立复验.json'
def verify(db,pins):
    task_check()
    guard(OUT,5<<30)
    bind(REPORT,'05fcb38148ee0e99df2a8d67fb758522fe46712792de962a736d880b6bf105cb',pins)
    correction=ROOT.parent/'端点合并-724039ca711c/边界差异.json'
    bind(correction,'3b8d79f64b1e7c823b4dfac69014dd76e62513cb98b267a86d6e67f1b292dcb5',pins)
    r=read(REPORT)
    for n,h in r['pins'].items():check(sha(Path(n))==h,n)
    for n,h in r['files'].items():check(sha(ROOT/'汇总'/n)==h,n)
    files=[]
    dates=[]
    q=db.execute
    for y,m in r['parts'].items():
        meta=Path(m['path'])
        bind(meta,m['digest'],pins)
        info=read(meta)
        for f,h in info['pins'].items():check(sha(Path(f))==h,f)
        dates.append(str(CLOCK.parent/y/'日期证据.parquet'))
        files.append(bind(meta.parent/'links.parquet',info['links'],pins))
    db.read_parquet(files).create_view('w')
    db.read_parquet(dates,filename=True).create_view('daily')
    db.read_parquet(str(ROOT/'汇总/逐日问题.parquet')).create_view('queue')
    check(q("select count(*),count(distinct(sid,d)),sum(links),sum(entry_links+exit_links),countif(d is null) from queue").fetchall()==[(100260,100260,404581,404581,0)],'queue')
    check(q("select count(*),countif(t2 is null and k2='NO_CALENDAR') from w where reason='NO_CALENDAR'").fetchall()==[(658,658)],'calendar')
    q("""create temp table marks as with endpoints as (select sid,ver,horizon,reason,least(r1,r2,r3) position0,
        unnest([t1,t2]) d,unnest([k1,k2]) state,unnest([z1,z2]) z,unnest([o1,o2]) o,unnest([v1,v2]) v,
        unnest([p1,p2]) p,unnest([1,2]) loc from w)
        select sid,d,state,z,o,v,p,count(*) links,countif(position0<=20) top_n,countif(loc=1) entry_n,
        countif(reason='IN_PERIOD' and horizon=1 and position0<=20) main_top,countif(reason='IN_PERIOD' and horizon=1) main_n
        from endpoints where d is not null and (state='ABSENT' or z or o or v or p in (0,3)) group by all""")
    check(not q("""select 1 from marks m full outer join queue t using(sid,d) where
        (m.state,z,o,v,p,m.links,top_n,entry_n,main_top,main_n) is distinct from
        (t.state,t.is_zero,t.invalid_open,t.invalid_volume,t.cmp,t.links,t.seat_links,t.entry_links,t.main_seat_links,t.main_links)
        limit 1""").fetchall(),'points')
    q("""create temp table gaps as select * from w where reason='IN_PERIOD' and horizon=1 and (k1<>'ONE_KEY' or k2<>'ONE_KEY')""")
    check(q("select count(*),count(distinct(ver,signal_day,sid)),countif(k2='ABSENT') from gaps").fetchall()==[(2659,)*3],'primary')
    q("""create temp table marks0 as select sid,d,day_mask,c2,cast(regexp_extract(filename,'/([0-9]{4})/日期证据',1) as integer) yr
        from daily where sid in(select sid from gaps)""")
    q("""create temp table observed as select g.*,s.day_mask&4>0 on_day,t.c2-s.c2 pre_n,t.day_mask&4>0 at_entry
        from gaps g join marks0 s on s.sid=g.sid and s.d=g.signal_day and s.yr=year(g.signal_day)
        join marks0 t on t.sid=g.sid and t.d=g.t1 and t.yr=s.yr""")
    check(q('select count(*) from observed').fetchall()==[(2659,)],'calendar')
def reconcile(db,pins,td):
    q=db.execute
    for src,h,view in [(TICK,'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8','ids'),
                    (EVENTS,'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254','actions')]:
        bind(src,h,pins)
        db.read_parquet([bind(Path(path),v,pins) for path,v in read(src)['files'].items()],hive_partitioning=False).create_view(view)
    q("""create temp table e as select permaticker::int sid,ticker,date::date event_day,action,contraticker
          from actions join ids using(ticker) where "table"='stocks' and action in
        ('delisted','voluntarydelisting','regulatorydelisting','bankruptcyliquidation','acquisitionby','acquisitioncash',
         'acquisitionstock','acquisitionelectstock','acquisitionelectcash','mergerto','mergerfrom','spacmerger')""")
    q("""create temp table events as select g.*,e.ticker,e.event_day,e.action,e.contraticker,
        case when event_day=signal_day then 'SIGNAL' when event_day<t1 then 'BEFORE_ENTRY' when event_day=t1 then 'ENTRY'
          when event_day=t2 then 'EXIT' when event_day<t2 then 'BETWEEN' else 'NO_MATCH' end timing
        from observed g left join e on g.sid=e.sid and e.event_day between g.signal_day and g.t2""")
    check(not q("""select 1 from events group by ver,sid,signal_day,pre_n,end_events,on_day,at_entry
          having countif(timing in ('BEFORE_ENTRY','ENTRY'))<>pre_n or countif(timing='ENTRY')>0 is distinct from at_entry
          or countif(timing='SIGNAL')>0 is distinct from on_day or countif(timing in ('BETWEEN','EXIT'))<>end_events limit 1""").fetchall(),'event dates')
    q("""create temp table joined as select ver,sid,signal_day,cohort,t1,t2,k1,k2,r1,r2,r3,
         any_value(ticker) ticker_hint, min(event_day) first_event,max(event_day) last_event,count(event_day) event_rows,
         string_agg(distinct action, '|' order by action) types,string_agg(distinct timing,'|' order by timing) timing,
         coalesce(bool_or(action in ('delisted','voluntarydelisting','regulatorydelisting','bankruptcyliquidation')),false) removed,
         coalesce(bool_or(action like 'acquisition%'),false) acquired,
         coalesce(bool_or(action like 'merger%' or action='spacmerger'),false) merged
         from events group by ver,sid,signal_day,cohort,t1,t2,k1,k2,r1,r2,r3""")
    check(q('select count(*) from joined').fetchall()==[(2659,)],'match')
    for name,sql in [('逐窗事件','select * from joined order by ver,signal_day,sid'),('原始事件定位','select ver,sid,signal_day,t1,t2,ticker,event_day,action,contraticker,timing from events order by ver,sid,signal_day,event_day,action,contraticker')]:
        q('copy ('+sql+') to ? (format csv,header)',[str(td/(name+'.csv'))])
    summary=q("""select ver,count(*),count(distinct sid),countif(event_rows>0),countif(removed),countif(acquired),countif(merged),
      countif(first_event<t1),countif(first_event=t1),countif(first_event>t1),countif(least(r1,r2,r3)<=20)
      from joined group by ver order by 1""").fetchall()
    csvfile(td/'汇总.csv',[['版本','缺键窗口','证券编号数','有终止线索','退市或清算类','收购类','合并类','首个事件在入场前','在入场当日','在入场之后','前20窗口'],*summary])
    print(summary)
    return summary
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=ROOT) as tmp:
        pins={}
        verify(db,pins)
        td=Path(tmp)
        s=reconcile(db,pins,td)
        proof=dict(program=sha(CODE),pins=pins,summary=[list(r) for r in s],files={f.name:sha(f) for f in td.iterdir()},formal=False,
           scope='仅段内主期限的可评分同池。原年季混合及年报直核不相加。按永久号关联当版主代码，D007 与事件计数同源。多种事件可重叠，不代表因果、真实交易日、停牌生效时刻或结算。不得反向筛选。',returns_read=False,labels_released=0)
        write(td/AUDIT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(AUDIT)==proof and all(sha(OUT/f)==d for f,d in proof['files'].items()),'artifacts')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT))
