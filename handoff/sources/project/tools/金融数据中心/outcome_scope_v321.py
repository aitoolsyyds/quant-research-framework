"""Sealed pre-outcome audit. Resolve overlays on the entire exception population before counting."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
import csv
from center import read,sha,M,check,guard,write,external_output_lock
from normalize import connect
from trial_v32 import task_check,record,bind,csvfile
from history_members_v321 import PROTOCOL,FIXED,CAL,LABEL,SEG
from preregister_v31 import validate
from endpoint_queue_v321 import REPORT as QUEUE
from suspension_v321 import REPORT as CHANGE,LAST,GATE
from verify_suspension_v321 import AUDIT
CODE=Path(__file__).resolve()
OUT=QUEUE.parent/('五法逐窗-'+sha(CODE)[:12])
REPORT=OUT/'验算.json'
KEY='ver,signal_day,horizon,branch'
FLAGS={'missing':"k1!='ONE_KEY' or k2!='ONE_KEY'",'zero_volume':'z1 or z2','bad_open':'o1 or o2',
       'bad_volume':'v1 or v2','large_diff':'p1=3 or p2=3','has_end_event':'end_events>0'}
METHODS=['cm','cg','eq','up','down']
def setup(db):
    task_check()
    pins={}
    bind(AUDIT,'fcc5e2073cf3d0181d0fa3941dc0ab392ab5fd0c971c68b53e844e25a6c6c860',pins)
    bind(CHANGE,read(AUDIT)['pins'][str(CHANGE)],pins)
    for p,h in [(LAST,read(CHANGE)['pins'][str(LAST)]),(GATE,read(CHANGE)['pins'][str(GATE)]),
        (PROTOCOL,FIXED[PROTOCOL]),(CAL,FIXED[CAL]),(QUEUE,'05fcb38148ee0e99df2a8d67fb758522fe46712792de962a736d880b6bf105cb')]:
        bind(p,h,pins)
    def src(meta,n):return bind(meta.parent/n,read(meta)['files'][n],pins)
    plan=read(Path(src(PROTOCOL,'五榜验证规则.json')))
    validate(plan)
    check(read(PROTOCOL)['authority_to_open'] is False and not read(AUDIT)['returns_read'],'protocol')
    data=[]
    for y,ref in sorted(read(QUEUE)['parts'].items()):
        f=Path(ref['path'])
        bind(f,ref['digest'],pins)
        check(not read(f)['returns_read'] and f.parent.name==y,'partition')
        data.append(bind(f.parent/'links.parquet',read(f)['links'],pins))
    check(len(data)==11,'partitions')
    db.read_parquet(data).create_view('issues')
    db.read_parquet([src(p,'重排全池.parquet') for p in [LAST,CHANGE]]).create_view('delta')
    db.read_csv(src(CHANGE,'逐窗核对.csv')).create_view('w')
    db.read_parquet(src(CAL,'观察起止时间.parquet')).create_view('cal')
    db.read_csv(src(CHANGE,'开盘限制.csv'),all_varchar=True).create_view('holds')
    db.read_parquet(src(GATE,'常规开盘例外.parquet')).create_view('terminal')
    q=db.execute
    q("set timezone='America/New_York'")
    check(q("""select count(*),count(distinct (ver,branch,signal_day,horizon)),
        countif(w.reason<>c.reason or w.cohort<>c.cohort or c.opened is distinct from false
            or c.entry::date<>start_d or c.endpoint::date is distinct from stop_d)
        from w join cal c using(freq,signal_day,horizon)""").fetchall()==[(25296,25296,0)],'calendar')
    check(q("select count(*),count(distinct(d,sid)),count(distinct d) from delta").fetchall()==[(86289,86289,36)],'patches')
    q("""create temp table mapped as select i.*,a.d changed,a.rise,a.fall,a.up_rank,a.down_rank from issues i
      left join delta a on i.freq='short' and i.signal_day=a.d::date and a.sid='SHARADAR:'||i.sid""")
    check(not q("""select 1 from mapped where freq='short' and signal_day in (select d::date from delta)
        and (changed is null or up_rank is distinct from r1 or down_rank is distinct from r2 or
        (rise is null and sid not in (120563,198795))) limit 1""").fetchall(),'map')
    q("""create temp table active as select * exclude(changed,rise,fall,up_rank,down_rank)
         replace(if(changed is null,r1,rise) as r1, if(changed is null,r2,fall) as r2)
         from mapped where changed is null or rise is not null""")
    q("""create temp table restrictions as select distinct * from (
         select 证券编号::int sid,代码 sym,预定开盘UTC[:10]::date dt from holds
         union select id,ticker,terminal_date::date from terminal where not regular_open_allowed)""")
    check(q("select count(*) from restrictions").fetchall()==[(5,)],'restrictions')
    q("""create temp table per_method as select a.*,b.branch,b.rnk from active a cross join lateral
      (values(if(a.freq='short','up','cm'),a.r1),(if(a.freq='short','down','cg'),a.r2),('eq',a.r3)) b(branch,rnk)
      where b.rnk is not null""")
    counts=','.join(f'countif({s}) {k},countif(({s}) and rnk<=20) top_{k}' for k,s in FLAGS.items())
    q(f"create temp view recount as select {KEY},{counts} from per_method group by all")
    compare=' or '.join(f'w.{p}{k} is distinct from coalesce(t.{p}{k},0)' for k in FLAGS for p in ['','top_'])
    check(not q(f"select 1 from w full join recount t using({KEY}) where {compare} or w.freq is null limit 1").fetchall(),'full recount')
    return pins,plan
def measure(db,td,plan):
    q=db.execute
    q("""create temp table stops as select a.ver,a.sid,r.sym,a.signal_day,a.horizon,a.branch,a.rnk,a.cohort,a.reason,
        r.dt,if(r.dt=t1,'拟入场','拟退出') edge,if(r.dt=t1,k1,k2) quote_key from per_method a
        join restrictions r on a.sid=r.sid and r.dt in (a.t1,a.t2)""")
    q("""copy (select * from stops order by sym,edge,signal_day,ver,branch,horizon)
        to ? (format csv,header)""",[str(td/'已知停牌关联.csv')])
    q("""copy (select * from active order by ver,signal_day,horizon,sid)
        to ? (format parquet,compression zstd)""",[str(td/'逐股例外.parquet')])
    q("""create temp table grid as select w.*,coalesce(s.halt,0) halt,coalesce(s.hit,0) hit,
       (missing+zero_volume+bad_open+bad_volume+coalesce(s.halt,0)=0) base_ok,
       (top_missing+top_zero_volume+top_bad_open+top_bad_volume+coalesce(s.hit,0)=0) front_ok
       from w left join (select ver,signal_day,horizon,branch,count(*) halt,countif(rnk<=20) hit from stops group by all) s
       using(ver,signal_day,horizon,branch) where ver!='原年季混合'""")
    check(q("select count(*),countif(seats!=20),countif(base_ok and not front_ok) from grid").fetchall()==[(23712,0,0)],'size')
    check(not q("""select 1 from grid group by signal_day,horizon,freq having count(*)<>if(freq='long',3,2)
        or count(distinct(scored,missing,zero_volume,large_diff,bad_open,bad_volume,has_end_event,halt))!=1 limit 1""").fetchall(),'matched cohorts')
    head='方法 版本 期限 单位 样本段 预定期数 跨界 日历缺口 仅回顾 段内可检查期数 前20有基础缺口期数 同池有基础缺口期数 仅同池其他股有基础缺口期数 同池基本齐备期数 同池有较大差异期数 同池有终止事件期数 段内股票观察数 前20观察数 同池缺起止键 前20缺起止键 同池零量 前20零量 已核停牌关联 前20已核停牌关联 基础齐备且未触发价差或终止的期数 已开放期数'.split()
    rows=[head]
    for key,m in zip(METHODS,plan['methods'],strict=True):
        for h in [m['primary'],*m['additional']]:
            for c in SEG:
                a,b,g,r=q("""select count(*),countif(reason='CROSS_BOUNDARY'),countif(reason='NO_CALENDAR'),
                 countif(reason='RETROSPECTIVE_ONLY') from grid where branch=? and horizon=? and cohort=?""",[key,h,c]).fetchone()
                vals=q("""select count(*),countif(not front_ok),countif(not base_ok),countif(front_ok and not base_ok),
                 countif(base_ok),countif(large_diff>0),countif(has_end_event>0),sum(scored),sum(seats),sum(missing),
                 sum(top_missing),sum(zero_volume),sum(top_zero_volume),sum(halt),sum(hit),countif(base_ok and large_diff+has_end_event=0)
                 from grid where reason='IN_PERIOD' and branch=? and horizon=? and cohort=?""",[key,h,c]).fetchone()
                check(vals[0]+b+g+r==a and a>0,'split')
                rows.append([LABEL[key],m['variant'],h,'月' if m['line']=='long' else '交易日',SEG[c],a,b,g,r,*[int(x) if x is not None else '' for x in vals],0])
    check(len(rows)==61 and all(len(r)==len(head) for r in rows),'matrix')
    csvfile(td/'五法分期.csv',rows)
    csvfile(td/'主期限比较.csv',[head]+[r for r in rows[1:] if r[2]==1 and r[4]=='比较'])
    q("""copy (select * from grid order by signal_day,horizon,branch) to ? (format parquet,compression zstd)""",[str(td/'逐期资格检查.parquet')])
    names=['freq','cohort','side0','sid','dt']
    q("""create temp table work as with lines as (select a.freq,a.cohort,a.sid,a.signal_day,
        least(r1,r2,r3)<=20 is_top,b.* from active a cross join lateral
        (values('entry',a.t1,a.k1,a.z1,a.o1,a.v1,a.p1),('exit',a.t2,a.k2,a.z2,a.o2,a.v2,a.p2))
        b(side0,dt,key0,zero0,op,vol,cmp) where a.ver!='原年季混合' and horizon=1 and reason='IN_PERIOD')
        select l.sid,l.dt,bool_or(is_top) in_top,count(*) uses,string_agg(distinct freq||':'||side0,',' order by freq||':'||side0) roles,
          any_value(key0) state0,any_value(zero0) zero0,any_value(cmp) cmp,any_value(r.sym) blocked_symbol
          from lines l left join restrictions r using(sid,dt)
          where key0!='ONE_KEY' or zero0 or op or vol or cmp in (0,3) or r.sym is not null group by l.sid,l.dt""")
    q("""copy (select * from work order by in_top desc,uses desc,sid,dt) to ? (format csv,header)""",[str(td/'主期限合并核对.csv')])
    return [list(r) for r in q('select in_top,count(*),sum(uses)::int,count(distinct sid) from work group by 1 order by 1').fetchall()]
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as tmp:
        td=Path(tmp)
        pins,plan=setup(db)
        impacted=measure(db,td,plan)
        report=dict(code=sha(CODE),pins=pins,files={f.name:sha(f) for f in td.iterdir()},cases=impacted,
          formal=False,returns_read=False,labels_released=0,authority_to_open=False,
          scope='五法四期限分段。前20为同池子集。基础缺口含键缺失、零量、无效开盘或成交量及已核停牌关联。仅以既有例外和申报映射核停牌，不代表全量停牌史。未含实际支付、校准、全池资格与样本独立性。任何子集不得直接打开收益。')
        write(td/REPORT.name,report)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==report and all(sha(OUT/n)==h for n,h in report['files'].items()),'audit')
        record('04',REPORT)
        print(REPORT,sha(REPORT),impacted)
