"""Full-session delay scenario, no replacement prices for an unpriced original row."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,inputs
from verify_returns_v40 import X
from delay_v40 import OUT as BASE
CODE=Path(__file__).resolve()
OUT=X/('延后一日-'+sha(CODE)[:12])
NOTE='开发段压力情景。原信号、名单和分母不变。入场和观察终点同时后移一个交易日，原缺口不填。最后一个短线观察终点超出开发段，单列，未读取后续行情。'
def load(db):
    pins=inputs(db)
    db.fetchall()
    meta=BASE/'复验.json'
    check(sha(meta)=='c1e6a3de61ddcfd06ab495b7b4e707c1df5e2920e6aa9be79cb0bf57234eb801',meta)
    pins[str(meta)]=sha(meta)
    for name,h in read(meta)['files'].items():
        check(sha(BASE/name)==h,name)
        pins[str(BASE/name)]=h
    db.read_parquet(str(BASE/'逐股双时点.parquet')).create_view('p')
    db.read_csv(str(BASE/'逐期时点.csv')).create_view('prior')
    return pins
def quote(db):
    q=db.execute
    q("""create temp table cal as select dt,lead(dt) over(order by dt) nxt from
       (select distinct date::date dt from stocks)""")
    q("""create temp table dates as select w.lane,w.d,w.en,w.ex,a.nxt start2,b.nxt end2,w.scored_n
       from w join cal a on a.dt=w.en join cal b on b.dt=w.ex""")
    check(q("""with check0 as (select *,lead(start2) over(partition by lane order by d) later from dates)
        select count(*),countif(end2 is null),countif(end2 is null and lane='short' and ex=date '2020-12-31'),
        countif(start2 is null or start2<=en or end2<=ex or end2<=start2 or year(end2)>2020
            or end2<>later or (lane='short' and start2<>ex)) from check0""").fetchall()==[(1578,1,1,0)],'boundary')
    q("""create temp table shifted as
       select p.lane,p.d,p.sid,p.ticker,p.cm,p.cg,p.eq,p.up_r,p.down_r,p.en,p.ex,p.status,p.ret,p.extra,
         p.op1,p.op2,p.c1,p.c2,p.late,p.late_extra,p.late_entry,p.late_entry_extra,
         w.start2,w.end2,w.scored_n,a.open::double a,b.open::double b,a.volume::double va,b.volume::double vb,
         (a.open::double between a.low::double and a.high::double and a.low::double>0 and a.volume::double>0
              and isfinite(a.open::double+a.volume::double+a.high::double)) ok1,
         (b.open::double between b.low::double and b.high::double and b.low::double>0 and b.volume::double>0
              and isfinite(b.open::double+b.volume::double+b.high::double)) ok2
       from p join dates w using(lane,d,en,ex)
       left join stocks a on a.ticker=p.ticker and a.date::date=w.start2 and w.end2 is not null
       left join stocks b on b.ticker=p.ticker and b.date::date=w.end2""")
    check(q("""select count(*),count(distinct(lane,d,sid)),countif(lane='short' and end2 is not null and a is distinct from op2)
          from shifted""").fetchall()==[(2490063,2490063,0)],'shifted quotes')
    q("""create temp table other as select ticker,date::date dt,action from actions
         union all select contraticker,date::date,'other:'||action from actions
         where contraticker is not null and contraticker<>ticker and contraticker<>''""")
    q("""create temp table flags as select s.lane,s.d,s.sid,
        string_agg(distinct a.action,',' order by a.action) additional_action
        from shifted s join other a on s.ticker=a.ticker and s.end2=a.dt
        where a.action not in ('dividend','split','relation','acquisitionof') group by 1,2,3""")
    q("""create temp table stages as select s.*,additional_action,
       case when end2 is null then 'BOUNDARY' when ret is null then 'ORIGINAL_'||status
          when ok1 is not true then 'START_UNAVAILABLE' when ok2 is not true then 'END_UNAVAILABLE'
          when additional_action is not null then 'NEW_ACTION' else 'PAIRED' end outcome
       from shifted s left join flags using(lane,d,sid)""")
def cash(db):
    q=db.execute
    q("""create temp table payments as select ticker,date::date dt,sum(value::decimal(36,15)) amount,count(*) multiplicity
        from actions where action='dividend' group by 1,2""")
    q("""create temp table dist as with held as (
       select z.lane,z.d,z.sid,z.start2,z.end2,z.a,z.b,p.dt,p.amount,p.multiplicity,
           s.close::double as px,s.volume::double vol,
           exists(select 1 from other h where h.ticker=z.ticker and h.dt>z.d and h.dt<=z.end2
                and h.action like '%split%') as split_review
       from stages z join payments p on z.ticker=p.ticker and p.dt>z.start2 and p.dt<=z.end2
       left join stocks s on s.ticker=z.ticker and s.date::date=p.dt and p.dt<z.end2
       where z.outcome='PAIRED')
       select *,case when multiplicity<>1 or amount is null or amount<=0 or split_review then 'REVIEW'
          when dt=end2 then 'EXIT_CASH'
          when isfinite(px+vol) and px>0 and vol>0 then 'REINVEST' else 'REVIEW' end disposition from held""")
    q("""create temp table delayed as with flows as (
         select lane,d,sid,count(*) div_count,countif(disposition='REVIEW') missing,
           max(b)/max(a)*(product(1+case when disposition='REINVEST' then amount/px
             when disposition='EXIT_CASH' then amount/b else 0 end)-1) inc
         from dist group by 1,2,3)
       select z.* exclude(ok1,ok2),coalesce(div_count,0) cash_events,coalesce(missing,0) cash_pending,
          case when outcome='PAIRED' then b/a-1 end new_price,
          case when outcome='PAIRED' and coalesce(missing,0)=0 then coalesce(inc,0) end new_extra
       from stages z left join flows using(lane,d,sid)""")
    check(q("""select count(*),countif(new_price is not null and (ret is null or end2 is null or start2<=d
      or not isfinite(new_price) or new_price<=-1)),countif(outcome='PAIRED' and (new_extra is null)<>(cash_pending>0))
       from delayed""").fetchall()==[(2490063,0,0)],'observed')
def run(db,td):
    pins=load(db)
    quote(db)
    cash(db)
    q=db.execute
    q("""copy (select * from delayed order by lane,d,sid) to ? (format parquet,compression zstd)""",[str(td/'一日延迟逐股.parquet')])
    q("copy (select * from dist order by lane,d,sid,dt) to ? (format csv,header)",[str(td/'一日延迟分红.csv')])
    q("copy (select * from dates order by lane,d) to ? (format csv,header)",[str(td/'延迟时钟.csv')])
    return pins,q("""select lane,outcome,count(*),countif(cash_pending>0) from delayed group by 1,2 order by 1,2""").fetchall()
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

