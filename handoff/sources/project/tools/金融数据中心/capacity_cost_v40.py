"""Two-sided turnover, participation stress and break-even bounds. No fills assumed."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha
from capacity_v40 import OUT as A,D,L,X
CODE=Path(__file__).resolve()
OUT=X/('成交压力-'+sha(CODE)[:12])
NOTE='压力测试，非实际交易成本。持仓未核总值仅在估算换手时限为期初两倍。参与率分母为决策前20个交易日均成交额，缺失可能触发附加成本。保留每笔缺口与全部权重。'
def run(db,td):
    pins={}
    for folder,h,f,v in [(A,'ce978c36ab69d9f802e3867cd4c4d15987038548a25d240f58387318e3dac433','逐股换仓区间.parquet','legs'),
       (D,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f','逐期权重漂移.csv','r'),
       (L,'f83f907b44cef3cd7e728e89fe00188033d6f5a9a6ad206f30c82783eb4b69ab','逐期分层.csv','g')]:
        receipt=folder/'复验.json'
        check(sha(receipt)==h,receipt)
        pins[str(receipt)]=h
        p=folder/f
        pins[str(p)]=read(receipt)['files'][f]
        check(sha(p)==pins[str(p)],p)
        (db.read_csv if f.endswith('.csv') else db.read_parquet)(str(p)).create_view(v)
    q=db.execute
    q("""create temp table bounds as select if(total=70,'long','short') lane,method,scope,d obs,
       top_stress_lo lo,top_stress_hi hi from r union all
       select distinct if(total=70,'long','short'),'pool','all',d,pool_stress_lo,pool_stress_hi from r""")
    # For a flagged subset the total upper bound cannot exceed whole-book turnover
    # less unavoidable trades in its complement. Unknown ADV can be on either side.
    q("""create temp table flags as with tests as (
       select lane,method,scope,obs,sid,tmin,tmax,adv,tier,aum,
         tier<>'unknown' and if(aum=0,tier='low',tmin*aum>0.01*adv) as certain,
         tier='unknown' or if(aum=0,tier='low',tmax*aum>0.01*adv) as possible
       from legs cross join (values (0),(10000),(100000),(1000000)) sizes(aum)),
       agg as (select lane,method,scope,obs,aum,countif(certain and tmin>0) definite_legs,
         countif(possible and tmax>0) possible_legs,countif(tier='unknown' and tmax>0) unknown_legs,
         fsum(if(certain,tmin,0.)) must,fsum(if(possible,tmax,0.)) may,
         fsum(if(not possible,tmin,0.)) outside_lo,fsum(if(not certain,tmax,0.)) outside_hi,
         fsum(if(tier='unknown',tmax,0.)) untallied,fsum(if(tier<>'unknown',tmin,0.)) visible
        from tests group by all)
       select *,greatest(must,lo-outside_hi,0.) flagged_lo,
        greatest(0.,least(may,hi-outside_lo)) flagged_hi,greatest(0.,least(untallied,hi-visible)) unseen_hi
        from agg join bounds using(lane,method,scope,obs)""")
    check(q("""select count(*),countif(flagged_lo>flagged_hi+1e-9 or flagged_hi>hi+1e-9 or unseen_hi>flagged_hi+1e-9)
      from flags""").fetchall()==[(32120,0)],'risk bounds')
    q("""create temp table panel2 as with attrib as (
      select method,scope,d obs,sum(price_diff)+sum(dividend_diff) original,
         sum(if(tier='low',coalesce(price_diff,0)+coalesce(dividend_diff,0),0)) low_contribution
      from g group by 1,2,3)
      select a.method,a.scope,a.obs,a.aum,r.seq,r.total,r.gross,b.low_contribution,b.original,
        a.definite_legs,a.possible_legs,a.unknown_legs,a.unseen_hi,a.lo top_lo,a.hi top_hi,
        p.lo base_lo,p.hi base_hi,a.flagged_lo top_flag_lo,a.flagged_hi top_flag_hi,
        p.flagged_lo pool_flag_lo,p.flagged_hi pool_flag_hi,
        r.gross-.005*(a.hi-p.lo) net_lo,r.gross-.005*(a.lo-p.hi) net_hi,
        r.gross-.005*a.hi free_lo,r.gross-.005*a.lo free_hi,
        r.gross-.005*(a.hi-p.lo+a.flagged_hi-p.flagged_lo) extra_lo,
        r.gross-.005*(a.lo-p.hi+a.flagged_lo-p.flagged_hi) extra_hi
       from flags a join flags p on p.lane=a.lane and p.obs=a.obs and p.aum=a.aum and p.method='pool'
       join r on a.method=r.method and a.scope=r.scope and a.obs=r.d
       join attrib b on b.method=a.method and b.scope=a.scope and b.obs=a.obs""")
    check(q("""select count(*),count(distinct(method,scope,obs,aum)),
        countif(abs(original-gross)>1e-9 or original is null or extra_lo>extra_hi+1e-10 or net_lo>net_hi+1e-10)
        from panel2""").fetchall()==[(25808,25808,0)],'period totals')
    q("""create temp table results as
        with stats as (select method,scope,aum,segment,count(*) periods,avg(gross)*100 gross_pp,avg(low_contribution)*100 low_pp,
          avg(top_lo)*100 traded_lo,avg(top_hi)*100 traded_hi,avg(top_flag_lo)*100 flag_lo,avg(top_flag_hi)*100 flag_hi,
          avg(unseen_hi)*100 unseen_hi,countif(definite_legs>0) exceed_periods,countif(unknown_legs>0) unknown_periods,
          avg(net_lo)*100 net_lo_pp,avg(net_hi)*100 net_hi_pp,avg(free_lo)*100 free_lo_pp,avg(free_hi)*100 free_hi_pp,
          avg(extra_lo)*100 extra_lo_pp,avg(extra_hi)*100 extra_hi_pp,
          avg(net_lo-low_contribution)*100 no_low_lo_pp,avg(net_hi-low_contribution)*100 no_low_hi_pp,
          if(avg(net_lo)>0,avg(net_lo)*10000/nullif(avg(top_hi),0),NULL) headroom_bps,
          if(avg(net_hi)>0,avg(net_hi)*10000/nullif(avg(top_lo),0),NULL) headroom_best_bps,
          countif(extra_lo>0) wins_min,countif(extra_hi>0) wins_max
         from panel2 cross join lateral (values ('all'),(if(seq*2<=total,'first','last')),(year(obs)::varchar)) parts(segment)
         group by all) select * from stats""")
    check(q("select count(*),countif(periods<=0) from results").fetchall()==[(360,0)],'groups')
    # Fixed-entry turnover periods can be recomputed without portfolio drift or missing prices.
    check(q("""with first_buy as (select l.method,l.scope,a.aum,
      sum(if(l.adv>0 and if(a.aum=0,l.adv<500000,l.target*a.aum>.01*l.adv),l.target,0)) traded
      from legs l join panel2 a on l.obs=a.obs and a.method=l.method and a.scope=l.scope
       where a.seq=1 and l.new_name group by 1,2,3)
      select count(*),countif(abs(traded-top_flag_lo)>1e-8 or abs(top_hi-1)>1e-9)
      from first_buy join panel2 using(method,scope,aum) where seq=1""").fetchall()==[(40,0)],'independent first entry')
    for t,name in [('results','换仓压力汇总'),('panel2','逐期压力'),('flags','逐期边界')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(name+'.csv'))])
    return pins,dict(periods=6452,conditions=4,flags=32120,scenarios='0=ADV below 500000; 10000/100000/1000000=notional above 1% ADV',base_bps=50,extra_bps=50)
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

