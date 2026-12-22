"""Pair each known contribution with its actual entry and following rebalance demand.
Masks are ex post accounting partitions and cannot be used to select securities."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha
from session_volume_v40 import OUT as S,A,C,J,X
from stress_all_v40 import prepare
CODE=Path(__file__).resolve()
OUT=X/('成交受限贡献-'+sha(CODE)[:12])
NOTE='同一证券任一端、任一侧的换仓额触及界限时，两边均归入该组。每个持有窗口只分一次。原权重和原费用保留，未核收益未填。非模拟成交，未重选。'
def run(db,td):
    pins=prepare(db)
    for p,h,f,v in [(A,'ce978c36ab69d9f802e3867cd4c4d15987038548a25d240f58387318e3dac433','逐股换仓区间.parquet','legs'),
       (S,'43a845e5ed062a95ad7469911acd01ced935805bbd2cdf7e093550fde3b42efa','全日成交压力.csv','daycheck'),
       (C,'8d48cf092de60d00edaf0a168fbb4323df16b17950d77e9f848d026e2a06b6c1','逐期压力.csv','previous')]:
        meta=p/'复验.json'
        check(sha(meta)==h,meta)
        pins[str(meta)]=h
        pins[str(p/f)]=read(meta)['files'][f]
        check(sha(p/f)==pins[str(p/f)],p/f)
        (db.read_parquet if f.endswith('.parquet') else db.read_csv)(str(p/f)).create_view(v)
    q=db.execute
    q("""create temp table trades as select l.lane,method,scope,trade_dt,sid,target,tmin,tmax,
       case when s.open::double>0 and s.volume::double>0 then 100000/s.open::double/s.volume::double end ratio,
       s.close::double=s.closeunadj::double same_scale
       from legs l left join stocks s on l.ticker=s.ticker and s.date::date=l.trade_dt""")
    check(q("""select count(*) from (
       select method,scope,countif(tmin*ratio>1) over100,countif(tmin*ratio>.1) over10 from trades
       where method<>'pool' group by all) a join daycheck b using(method,scope)
       where b.aum=100000 and over100=legs100 and over10=legs10""").fetchall()==[(10,)],'share units')
    q("""create temp table linked as
       select s.*,w.scored_n n,w.en,w.ex,a.method chosen,a.scope sc,
           a.target,a.tmin low_a,a.tmax high_a,b.tmin low_b,b.tmax high_b,
           x.tmin low_x,y.tmin low_y,x.tmax high_x,y.tmax high_y,x.ratio r1,y.ratio r2
       from src s join w using(lane,d)
       join trades x on x.lane=s.lane and x.sid=s.sid and x.trade_dt=w.en and x.method='pool'
       join trades y on y.lane=s.lane and y.sid=s.sid and y.trade_dt=w.ex and y.method='pool'
       left join trades a on s.lane=a.lane and s.sid=a.sid and a.trade_dt=w.en and a.method<>'pool' and a.target>0
       left join trades b on b.lane=s.lane and b.sid=s.sid and b.trade_dt=w.ex and b.method=a.method and b.scope=a.scope""")
    check(q('select countif(chosen is not null and low_b is null) from linked').fetchall()==[(0,)],'close demand')
    q("""create temp table pair as with base as (
       select distinct lane,d,sid,n,ret,extra,cm,cg,eq,up_r,down_r,low_x,low_y,high_x,high_y,r1,r2 from linked),
       wt as (select lane,d,sid,n,ret,extra,method,scope,low_x,low_y,high_x,high_y,r1,r2,
           if(scope='top20',20,(n+4)//5) k,pos
           from base unpivot(pos for method in (cm,cg,eq,up_r,down_r))
           cross join (values ('top20'),('fifth')) a(scope))
       select w.lane,w.method,w.scope,w.d,w.sid,w.ret,w.extra,w.pos<=w.k picked,w.n,w.k,
          (if(w.pos<=w.k,1./w.k,0.)-1./w.n) weight_diff,
          (w.r1 is null or w.r2 is null) no_volume,
          greatest(greatest(w.low_x,a.low_a)*w.r1,greatest(w.low_y,a.low_b)*w.r2) demand_lo,
          greatest(greatest(w.high_x,a.high_a)*w.r1,greatest(w.high_y,a.high_b)*w.r2) demand_hi,
          (w.pos<=w.k) is distinct from (a.target>0 is true) mismatch
       from wt w left join (select lane,d,sid,chosen,sc,target,low_a,low_b,high_a,high_b from linked where chosen is not null) a
       on w.sid=a.sid and w.lane=a.lane and w.d=a.d and a.chosen=w.method and a.sc=w.scope""")
    check(q("""select count(*),countif(mismatch or demand_hi<demand_lo or (not no_volume and demand_hi is null))
       from pair""").fetchall()==[(10015648,0)],'both books')
    q("""create temp table cohorts as select method,scope,d,
       case when demand_lo>1 then 'over100' when demand_lo>.10 then 'over10'
            when no_volume then 'no_volume' when demand_hi>.10 then 'possible10' else 'within10' end band,
       count(*) n0,countif(picked) k0,countif(ret is null) no_price,countif(extra is null) no_cash,
       fsum(weight_diff*ret) price_part,fsum(weight_diff*extra) cash_part,
       fsum(if(ret is null,abs(weight_diff),0.)) unpriced_weight,fsum(weight_diff) bal
       from pair group by all""")
    q("""create temp table totals as with attribution as (
       select method,scope,d,sum(bal) bal,sum(price_part)+sum(cash_part) known,
         sum(if(band='over100',coalesce(price_part,0)+coalesce(cash_part,0),0)) impossible,
         sum(if(band in ('over100','over10'),coalesce(price_part,0)+coalesce(cash_part,0),0)) large_demand,
         sum(if(band='within10',coalesce(price_part,0)+coalesce(cash_part,0),0)) smaller,
         sum(unpriced_weight) unknown_px from cohorts group by 1,2,3)
       select a.*,p.gross,p.net_lo,p.net_hi from attribution a join previous p on
        a.d=p.obs and a.method=p.method and a.scope=p.scope where p.aum=100000""")
    check(q("""select count(*),countif((abs(known-gross)<1e-10 and abs(bal)<1e-10) is not true)
       from totals""").fetchall()==[(6452,0)],'gross reconciliation')
    q("""create temp table summary as select method,scope,count(*) periods,
       100*avg(known) gross_pp,100*avg(impossible) over100_pp,100*avg(large_demand) over10_pp,
       100*avg(smaller) within10_pp,100*avg(net_lo) net_lo_pp,100*avg(net_hi) net_hi_pp,
       100*avg(net_lo-impossible) rest100_lo,100*avg(net_hi-impossible) rest100_hi,
       100*avg(net_lo-large_demand) rest10_lo,100*avg(net_hi-large_demand) rest10_hi,
       100*avg(smaller+net_lo-known) smaller_lo,100*avg(smaller+net_hi-known) smaller_hi,
       100*avg(unknown_px) absolute_missing_pct from totals group by 1,2""")
    for t,f in [('summary','交易量与贡献'),('totals','逐期影响'),('cohorts','逐组权重')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(f+'.csv'))])
    return pins,dict(periods=6452,observations=10015648,account_usd=100000)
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

