"""Bound per-name turnover and trailing-volume demands. C diagnostic, never orders or fills."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha
from drift_v40 import OUT as D
from liquidity_v40 import OUT as L
from stress_all_v40 import prepare,X
CODE=Path(__file__).resolve()
OUT=X/('换仓与交易量-'+sha(CODE)[:12])
NOTE='仅开发段。按前一期持仓总值中未核部分不超过对应期初总值两倍估算换手区间。只限制换手，不填未知收益。按每次换仓前最近20个交易日成交额估计需求，非开盘实际成交能力。'
def run(db,td):
    pins=prepare(db)
    q=db.execute
    for p,h,name,table in [(D,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f','逐期权重漂移.csv','ref'),
            (L,'f83f907b44cef3cd7e728e89fe00188033d6f5a9a6ad206f30c82783eb4b69ab','逐期分层.csv','tiers')]:
        f=p/'复验.json'
        check(sha(f)==h,f)
        pins[str(f)]=h
        file=p/name
        pins[str(file)]=read(f)['files'][name]
        check(sha(file)==pins[str(file)],name)
        db.read_csv(str(file)).create_view(table)
    q("""create temp table calendar as select dt,row_number() over(order by dt) seq,lag(dt) over(order by dt) prior_day
       from (select distinct date::date dt from stocks)""")
    q("""create temp table windows as select w.lane,w.d,w.scored_n,w.en,w.ex,w.cutoff::date lock_dt,
          a.prior_day,b.prior_day final_lock,lead(w.en) over(partition by w.lane order by w.d) next_day
          from w join calendar a on a.dt=w.en join calendar b on b.dt=w.ex""")
    check(q("""select count(*),countif(lock_dt<>prior_day or (next_day is not null and next_day<>ex)
        or lock_dt>=en or final_lock>=ex) from windows""").fetchall()==[(1578,0)],'clock')
    q("""create temp table bars as
       select ticker,dt,case when seq-lag(seq,19) over win=19 and count(close::double*volume::double) over win=20
           and min(close::double) over win>0 and min(volume::double) over win>=0 then avg(close::double*volume::double) over win end adv,
           countif(volume::double>0) over win pos_days
       from stocks join calendar on date::date=dt semi join (select distinct ticker from pool) using(ticker)
       window win as (partition by ticker order by seq rows between 19 preceding and current row)""")
    q("""create temp table lots as with keys as (
         select s.*,p.ticker,w.scored_n n,w.en,w.ex from src s join pool p using(lane,d,sid)
         join windows w using(lane,d,en,ex)), exploded as (
         select lane,d,en,ex,sid,ticker,1+ret+extra wealth,n,method,pos
         from keys unpivot(pos for method in (cm,cg,eq,up_r,down_r)))
       select lane,d,en,ex,sid,ticker,wealth,method,scope,if(scope='top20',20,(n+4)//5) k
           from exploded cross join (values ('top20'),('fifth')) t(scope) where pos<=if(scope='top20',20,(n+4)//5)
       union all select lane,d,en,ex,sid,ticker,1+ret+extra,'pool','all',n from keys""")
    check(q("""select count(*) from (select lane,d,method,scope from lots group by all having
      count(*)<>min(k) or min(k)<>max(k) or count(distinct sid)<>count(*) or min(wealth)<0)""").fetchall()==[(0,)],'lots')
    q("""create temp table prior as
        select lane,method,scope,d,fsum(wealth) known,countif(wealth is null) missing
        from lots group by 1,2,3,4""")
    check(q("select count(*),countif(known is null or known<=0) from prior").fetchall()==[(8030,0)],'mass')
    print('turnover inputs verified',flush=True)
    # A retained known stock's weight declines as total unknown ending wealth increases.
    # An unresolved stock can take any share up to the aggregate bound, never all maxima together.
    q("""create temp table legs as with merged as (
       select coalesce(a.lane,b.lane) lane,coalesce(a.method,b.method) method,coalesce(a.scope,b.scope) scope,
           coalesce(a.d,b.d) d,coalesce(a.en,b.ex) trade_dt,coalesce(a.sid,b.sid) sid,coalesce(a.ticker,b.ticker) ticker,
           a.d is null terminal,b.d is null new_name,a.ticker is not null and b.ticker<>a.ticker as ticker_conflict,
           coalesce(1.0/a.k,0.) target,coalesce(b.wealth/(b.known+2*b.missing),0.) before_lo,
           case when b.d is null then 0. when b.wealth is null then 2*b.missing/(b.known+2*b.missing)
                else b.wealth/b.known end before_hi,
           b.d is not null and b.wealth is null as unresolved
       from lots a full join (select * from lots join prior using(lane,method,scope,d)) b
        on a.method=b.method and a.scope=b.scope and a.lane=b.lane and a.sid=b.sid and a.en=b.ex),
       ordered as (select m.* exclude(terminal),w.en is null terminal_exit,coalesce(w.d,m.d) obs,
         c.prior_day as lock_dt,greatest(target-before_hi,before_lo-target,0.) tmin,
         greatest(abs(target-before_hi),abs(target-before_lo)) tmax from merged m
         left join windows w on m.lane=w.lane and w.en=m.trade_dt join calendar c on c.dt=m.trade_dt)
       select a.* exclude(d),b.adv,b.pos_days,case when b.adv>0 and b.adv<500000 then 'low'
         when b.adv>=500000 then 'higher' else 'unknown' end tier
       from ordered a left join bars b on b.dt=a.lock_dt and b.ticker=a.ticker""")
    check(not q("""select 1 from legs group by lane,method,scope,trade_dt having
      abs(sum(target)-if(bool_and(terminal_exit),0.,1.))>1e-9 or sum(before_lo)>1.000000001
      or (not bool_and(new_name) and sum(before_hi)<0.999999999) or count(before_lo)<>count(*) limit 1""").fetchall(),'per trade totals')
    check(q("""select countif(ticker_conflict or tmin<0 or tmax<tmin or tmax>1.0000001 or lock_dt>=trade_dt or year(trade_dt)>2020),
       count(*)-count(distinct (lane,method,scope,trade_dt,sid)) from legs""").fetchall()==[(0,0)],'identity')
    check(not q("""with g as (select method,scope,obs d,tier,count(*) n from legs
        where method<>'pool' and target>0 group by all)
        select 1 from g full join tiers using(method,scope,d,tier)
        where coalesce(n,0)<>coalesce(selected,0) limit 1""").fetchall(),'liquidity drift')
    q("""create temp table totals as select lane,method,scope,obs,count(*) legs_n,sum(tmin) minimum,sum(tmax) maximum,
         countif(unresolved) unresolved_n,sum(target) target_sum,sum(before_lo) prior_low,sum(before_hi) prior_high
         from legs group by all""")
    check(q("""with sides as (select r.method,r.d,r.scope,r.top_stress_lo lo,r.top_stress_hi hi,r.top_unresolved u,
          if(r.total=70,'long','short') lane from ref r
          union all select distinct 'pool',d,'all',pool_stress_lo,pool_stress_hi,pool_unresolved,if(total=70,'long','short') from ref)
        select count(*),countif((abs(target_sum-1)<1e-9 and minimum<=lo+1e-9 and maximum>=hi-1e-9
         and unresolved_n>=u and (unresolved_n>0 or (abs(minimum-lo)<1e-9 and abs(maximum-hi)<1e-9))) is not true)
        from sides s full join totals t on s.d=t.obs and s.lane=t.lane and s.method=t.method and s.scope=t.scope""").fetchall()==[(8030,0)],'drift bounds')
    print('8030 portfolio dates reconciled',flush=True)
    q("""copy (select * from legs order by lane,method,scope,trade_dt,sid) to ? (format parquet,compression zstd)""",
       [str(td/'逐股换仓区间.parquet')])
    q("copy (select * from totals order by all) to ? (format csv,header)",[str(td/'逐期复核.csv')])
    return pins,dict(legs=q("select lane,count(*),countif(tier='unknown'),countif(terminal_exit),countif(unresolved) from legs group by 1 order by 1").fetchall())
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

