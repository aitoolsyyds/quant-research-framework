"""Rebuild trade legs on both matched schedules. Keep labels and costs fixed for attribution."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from tail_pair_v40 import OUT as TAIL,X,Y,rows,save
from capacity_v40 import OUT as OLD
CODE=Path(__file__).resolve()
OUT=X/('开盘金额与大涨复验-'+sha(CODE)[:12])
NOTE='10万美元固定名义本金，换手两倍估值情景。全日成交量为事后诊断；20日成交额只用交易前数据。阈值为敏感度分析，不能证明实际开盘成交。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for folder,h,files in [(TAIL,'06fb85461b5ab511d393836ec9fcd97826bf708133af66e3cca191a7a6e36cc4',['涨跌与费用.csv','逐期涨跌贡献.csv']),
        (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784',['一日延迟逐股.parquet']),
        (OLD,'ce978c36ab69d9f802e3867cd4c4d15987038548a25d240f58387318e3dac433',['逐股换仓区间.parquet'])]:
        meta=folder/'复验.json'
        check(sha(meta)==h and not read(meta)['formal'],meta)
        pins[str(meta)]=h
        for f in files:
            check(sha(folder/f)==read(meta)['files'][f],f)
            pins[str(folder/f)]=sha(folder/f)
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('paired')
    db.read_parquet(str(OLD/'逐股换仓区间.parquet')).create_view('old_legs')
    q=db.execute
    q("""create temp table cal as select dt,row_number() over(order by dt) i,lead(dt) over(order by dt) next_dt
        from (select distinct date::date dt from stocks)""")
    q("""create temp table bars as with p as (select ticker,date::date dt,open::double op,volume::double vol,
           close::double cl from stocks semi join (select distinct ticker from pool) using(ticker))
        select ticker,dt,op,vol,case when count(cl*vol) over b=20 and min(vol) over b>=0 and min(cl) over b>0
          and max(i) over b-min(i) over b=19 then avg(cl*vol) over b end adv,next_dt
          from p join cal using(dt) window b as (partition by ticker order by i rows between 19 preceding and current row)""")
    check(not q("""select 1 from paired a join pool b using(lane,d,sid) where a.ticker<>b.ticker or not b.identity_ok
        or a.cm is distinct from b.cm or a.cg is distinct from b.cg or a.eq is distinct from b.eq
        or a.up_r is distinct from b.up_r or a.down_r is distinct from b.down_r limit 1""").fetchall(),'frozen')
    print('bars ready',flush=True)
    for shift,en,ex,px,cash in [(0,'en','ex','ret','extra'),(1,'start2','end2','new_price','new_extra')]:
        q(f"""create or replace temp table lots as with a as (
             select lane,d,sid,ticker,{en} buy_dt,{ex} sell_dt,{px} px,1+{px}+{cash} wealth,
               scored_n n,cm,cg,eq,up_r,down_r from paired where end2 is not null),
             b as (select *,if(scope='top20',20,(n+4)//5) k from a
               unpivot(pos for method in (cm,cg,eq,up_r,down_r))
               cross join (values ('top20'),('fifth')) t(scope))
             select * from b where pos<=k""")
        check(not q("""select 1 from lots group by method,scope,d having count(distinct sid)<>min(k)
               or count(*)<>max(k) or min(wealth)<0 or min(buy_dt)<=d or max(sell_dt)>date '2020-12-31'""").fetchall(),'positions')
        q("""create or replace temp table legs as with old as (
            select *,sum(wealth) over w0 mass,2*countif(wealth is null) over w0 missing
            from lots window w0 as (partition by method,scope,d)),
          pairs as (select coalesce(a.method,b.method) method,coalesce(a.scope,b.scope) scope,
               coalesce(a.sid,b.sid) sid,coalesce(a.ticker,b.ticker) ticker,coalesce(a.buy_dt,b.sell_dt) dt,
               a.ticker<>b.ticker conflict,coalesce(1./a.k,0.) goal,coalesce(b.wealth/(b.mass+b.missing),0.) lo,
               case when b.sid is null then 0. when b.wealth is null then b.missing/(b.mass+b.missing)
                    else b.wealth/b.mass end hi
             from lots a full join old b on a.method=b.method and a.scope=b.scope and a.sid=b.sid and a.buy_dt=b.sell_dt),
          trade as (select *,greatest(0.,goal-hi,lo-goal)*100000 min_usd,
                         greatest(abs(goal-lo),abs(goal-hi))*100000 max_usd from pairs)
          select t.*,s.op,s.vol,p.adv,case when s.op>0 and s.vol>0 then min_usd/(s.op*s.vol) end day_share,
             case when p.adv>0 then min_usd/p.adv end adv_share from trade t
             left join bars s on t.ticker=s.ticker and t.dt=s.dt
             left join bars p on t.ticker=p.ticker and t.dt=p.next_dt""")
        check(not q("""select 1 from legs group by method,scope,dt having bool_or(conflict) or
               abs(sum(goal)-if(max(goal)>0,1.,0.))>1e-8 or count(*)<>count(distinct sid) or
               min(max_usd-min_usd)<-1e-8 or count(hi)<>count(*) limit 1""").fetchall(),'leg coverage')
        if shift==0:
            check(not q("""select 1 from legs l left join old_legs o on l.scope=o.scope and l.method=o.method
              and l.sid=o.sid and l.dt=o.trade_dt where l.dt<(select max(dt) from legs s where s.method=l.method)
              and (o.sid is null or abs(l.min_usd-100000*o.tmin)>1e-7 or abs(l.max_usd-100000*o.tmax)>1e-7
                 or (l.adv is null)<>(o.adv is null) or abs(l.adv-o.adv)>1e-7*greatest(l.adv,1.)) limit 1""").fetchall(),'original replication')
        q(f"""create or replace temp table checks as
            select {shift} as delay,l.method,l.scope,l.d,l.sid,l.ticker,l.pos,l.n,l.k,l.px,l.buy_dt,l.sell_dt,
              x.op buy_price,y.op sell_price,x.vol buy_vol,y.vol sell_vol,x.adv buy_adv,y.adv sell_adv,
              x.min_usd buy_min,y.min_usd sell_min,x.max_usd buy_max,y.max_usd sell_max,
              x.adv_share buy_ratio,y.adv_share sell_ratio,x.day_share buy_day,y.day_share sell_day,
              greatest(x.adv_share,y.adv_share) peak_adv,greatest(x.day_share,y.day_share) peak_day,
              x.adv_share is null or y.adv_share is null unknown_adv,
              x.day_share is null or y.day_share is null unknown_day
             from lots l join legs x on x.method=l.method and x.scope=l.scope and x.dt=l.buy_dt and x.sid=l.sid
             join legs y on y.method=l.method and y.scope=l.scope and y.dt=l.sell_dt and y.sid=l.sid""")
        check(q('select count(*) from checks').fetchone()==q('select count(*) from lots').fetchone()
           and not q("""select 1 from checks where px is not null and
             (unknown_day or abs(sell_price/buy_price-1-px)>1e-8) limit 1""").fetchall(),'prices')
        q("""copy (select * from checks where px>=.50 order by method,scope,d,sid) to ? (format parquet)""",
           [str(td/f'大涨席位-{shift}.parquet')])
        q(f"""copy (select method,scope,dt,count(*) legs,countif(min_usd>0 and day_share is null) missing_day,
                  countif(min_usd>0 and adv_share is null) missing_adv,countif(day_share>1.) above_day,
                  countif(day_share>.1) above_day10,countif(adv_share>.01) above_adv1,countif(adv_share>.1) above_adv10,
                  sum(min_usd) min_usd,sum(max_usd) loose_max
             from legs group by all order by all) to ? (header)""",[str(td/f'逐次交易压力-{shift}.csv')])
        q(f"""copy (select method,scope,d,count(*) chosen,countif(unknown_day) missing_day,
              countif(unknown_adv) missing_adv,countif(px>=.5) jumps,
              countif(px>=.5 and unknown_adv) jumps_unknown,
              countif(px>=.5 and peak_day>1.) jumps_over_day,
              countif(px>=.5 and peak_day>.1) jumps_day10,
              countif(px>=.5 and peak_adv>.01) jumps_adv1,
              countif(px>=.5 and peak_adv>.1) jumps_adv10,
              fsum(if(px>=.5,100*px/k,0.)) jump_pp,
              fsum(if(px>=.5 and peak_adv>.01,100*px/k,0.)) jump_adv1_pp,
              fsum(if(px>=.5 and peak_adv>.1,100*px/k,0.)) jump_adv10_pp,
              fsum(if(px>=.5 and peak_day>.1,100*px/k,0.)) jump_day10_pp
             from checks group by all order by all) to ? (header)""",[str(td/f'逐期席位压力-{shift}.csv')])
        print('checked',shift,flush=True)
    data=[]
    for t in ('0','1'):
        periods=rows(td/f'逐期席位压力-{t}.csv')
        for r in rows(TAIL/'涨跌与费用.csv'):
            if r['segment']!='all' or r['shift']!=t or r['cap']!='stress':continue
            a=[x for x in periods if x['method']==r['method'] and x['scope']==r['scope']]
            check(len(a)==int(r['periods']),'period count')
            for key in a[0]:
                if key.endswith('_pp'):r[key]=sum(float(x[key]) for x in a)/len(a)
                elif key not in ('method','scope','d'):r['total_'+key]=sum(int(x[key]) for x in a)
            check(abs(r['jump_pp']-float(r['jump_top']))<1e-9 and r['total_jumps']==int(r['jump_picks']),'jump totals')
            for b in ['lo','hi']:
                net=float(r['other25_pp_'+b])
                r['break_even_loss_share_'+b]=net/r['jump_pp'] if net>0 and r['jump_pp']>0 else None
                r['after_20pct_shortfall_'+b]=net-.20*r['jump_pp']
            data.append(r)
    check(len(data)==40,'rows')
    save(td/'成交压力与临界值.csv',data)
    return pins,dict(rows=len(data),principal_usd=100000,months=70,days=1507)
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

