"""Separate frozen cohorts by trailing liquidity. No return-based selection or reweighting."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,read,sha,now,write,external_output_lock,connect
from stress_all_v40 import X,OUT as S,prepare
from venue_dates_v40 import OUT as V
CODE=Path(__file__).resolve()
OUT=X/('成交额与贡献-'+sha(CODE)[:12])

def run(db,td):
    q=db.execute
    q("""create temp table bars0 as with cal as (
          select distinct date::date dt from stocks),
        dates as (select dt,row_number() over(order by dt) seq from cal)
        select s.ticker,dates.dt,s.open::double op,s.close::double px,s.high::double hi,
               s.low::double lo,s.volume::double vol,
            case when seq-lag(seq,19) over win=19 and count(px*vol) over win=20
              then avg(px*vol) over win end adv
        from stocks s join dates on s.date::date=dates.dt semi join (select distinct ticker from pool) using(ticker)
        window win as (partition by ticker order by dates.seq rows between 19 preceding and current row)""")
    q("""create temp table calc as select s.*,p.ticker,w.cutoff::date lock_day,p.en,p.ex,a.adv,
        case when a.adv is null or a.adv<=0 then 'unknown' when a.adv<500000 then 'low' else 'higher' end tier,
        a.px prev_close,b.op,b.hi,b.lo,b.px,b.vol,b.vol*b.px day_proxy,
        b.lo=b.hi and b.lo=b.px and b.op=b.lo and b.px=a.px as unchanged
        from src s join pool p using(lane,d,sid) join w using(lane,d,en,ex)
        left join bars0 a on a.ticker=p.ticker and a.dt=w.cutoff::date
        left join bars0 b on b.ticker=p.ticker and b.dt=p.en""")
    check(q('select count(*),count(distinct(lane,d,sid)),countif(lock_day>=en) from calc').fetchall()==[(2490063,2490063,0)],'panel')
    check(q("""select count(*),countif((a.one_pct_adv is null)<>(c.tier='unknown')
        or abs(a.one_pct_adv-c.adv*.01)>1e-6*greatest(a.one_pct_adv,1.0)) from calc c
        join seats a using(lane,d,sid,en,ex,ticker)""").fetchall()==[(64520,0)],'trailing cross-check')
    q("""create temp table tall as select d,sid,ticker,method,pos,tier,adv,ret,extra,unchanged,
         count(*) over(partition by d,method) n from calc unpivot(pos for method in (cm,cg,eq,up_r,down_r))""")
    q("""create temp table groups0 as with legs as (
         select *,scope,if(scope='top20',20,ceil(n/5)::int) k from tall
         cross join (values ('top20'),('fifth')) t(scope))
         select method,d,scope,tier,count(*) pool_n,countif(pos<=k) selected,
           countif(pos<=k and ret is null) missing_top,countif(ret is null) missing_pool,
           countif(pos<=k and unchanged) unchanged_top,
           sum(if(pos<=k,ret/k,0)) top_part,sum(ret/n) base_part,
           sum((if(pos<=k,1./k,0.)-1./n)*ret) price_diff,
           sum((if(pos<=k,1./k,0.)-1./n)*extra) dividend_diff
         from legs group by 1,2,3,4""")
    db.read_csv(str(S/'逐期压力.csv')).create_view('previous')
    check(q("""with a as (select d,method,scope,sum(pool_n) n0,sum(selected) k0,sum(price_diff) px,
          sum(dividend_diff) div0,sum(top_part)-sum(base_part) alt from groups0 group by 1,2,3)
          select count(*),countif(n0<>n or k0<>k or abs(alt-px)>1e-10 or abs(px-price_diff)>1e-10
             or abs(div0-cash_diff)>1e-10) from a join previous using(method,d,scope)""").fetchall()==[(6452,0)],'reconcile')
    q("copy (select * from groups0 order by method,scope,d,tier) to ? (header,format csv)",[str(td/'逐期分层.csv')])
    q("""copy (select method,scope,tier,max(total) periods,sum(pool_n) pool_n,sum(selected) selected,
        sum(missing_top) missing_top,sum(missing_pool) missing_pool,sum(unchanged_top) unchanged_top,
        100*sum(groups0.price_diff)/max(total) price_pp,100*sum(dividend_diff)/max(total) cash_pp
        from groups0 join previous using(method,d,scope) group by 1,2,3 order by 1,2,3)
        to ? (format csv,header)""",[str(td/'成交额归因.csv')])
    q("""copy (select c.lane,c.d,c.ticker,c.sid,c.lock_day,c.en,c.ex,c.adv,c.tier,c.prev_close,c.op,c.hi,c.lo,c.px,
          c.vol,c.day_proxy,c.unchanged,c.ret,c.extra,a.pos,a.method,a.scored_n,a.jump,
          c.ret*(1./20-1./a.scored_n)*100/if(c.lane='long',70,1508) weighted_pp
          from calc c join seats a using(lane,sid,d,ticker)
          where c.unchanged or c.ticker in ('GXXM','HEIIQ','AGRX') or a.jump
          order by c.d,c.sid,a.method) to ? (header,format csv)""",[str(td/'重点席位.csv')])
    q("""copy (select method,ticker,count(*) seats_n,count(ret) priced,countif(unchanged) unchanged_n,
          100*sum(ret*(1./20-1./n))/1508 as net_seat_price_pp
          from tall where ticker in ('GXXM','HEIIQ','AGRX') and pos<=20 and method in ('up_r','down_r')
          group by 1,2 order by 1,2) to ? (header,format csv)""",[str(td/'三股全席位归因.csv')])

if __name__=='__main__':
    guard(OUT,8<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=prepare(db)
        for folder,h in [(V,'cad9f25f83897e33721157c312a4510a7e422aef4d9a0957582bcaf2dec6d9bd'),
           (S,'b5a6f63cca05022b6da04ed48abffbcbc36620ba517c507a13e55010bf2f4b93')]:
            f=folder/'复验.json'
            check(sha(f)==h and all(sha(folder/k)==v for k,v in read(f)['files'].items()),f)
            pins[str(f)]=h
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as t:
                td=Path(t)
                run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',
                  note='锁定日前含当日连续20日收盘价乘成交量均值，50万美元为既有流动性压力示例。未知单列。只分解相对同池贡献，不换股或重排。进场后全天成交额及价格不变仅供事后定位。',
                  files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(pins==doc['pins'] and all(sha(OUT/k)==h for k,h in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'))
        print((OUT/'三股全席位归因.csv').read_text())

