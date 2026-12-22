"""Attribute the 50% right tail symmetrically, including stocks outside each list."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha
from verify_returns_v40 import X,L
from stress_all_v40 import prepare
from capacity_cost_v40 import OUT as C,A
from long_common_v40 import OUT as U
from event_history import ROOT,tape
from kibot_reference import LEDGER,BRANCH,inventory,MODES
CODE=Path(__file__).resolve()
OUT=X/('大涨与可交易性-'+sha(CODE)[:12])
NOTE='保留原权重，比较双方持有期涨幅达到50%的价格贡献，不将删股视为规则。FINRA正量仅为同代码成交报送。Kibot三种调整选项属于同一来源。'
def run(db,td):
    pins=prepare(db)
    def bind(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    for folder,h,name,view in [(C,'8d48cf092de60d00edaf0a168fbb4323df16b17950d77e9f848d026e2a06b6c1','逐期压力.csv','prior'),
            (A,'ce978c36ab69d9f802e3867cd4c4d15987038548a25d240f58387318e3dac433','逐股换仓区间.parquet','legs'),
            (U,'9bbffa6668cbda007ef803b53dfe3681b657b4accbec699ab4a9a3d31b96a8e8','同池键与证据.parquet','u')]:
        meta=folder/'复验.json'
        bind(meta,h)
        f=bind(folder/name,read(meta)['files'][name])
        (db.read_csv if name.endswith('csv') else db.read_parquet)(f).create_view(view)
    timing=L/'开盘与事件时钟.json'
    bind(timing,'b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e')
    files=[]
    for y in range(2015,2021):
        m=L/str(y)/'核对.json'
        bind(m,read(timing)['parts'][str(y)])
        files.append(bind(m.parent/'日期证据.parquet',read(m)['files']['日期证据.parquet']))
    db.read_parquet(files).create_view('refq')
    q=db.execute
    q("""create temp table signals as select s.*,w.scored_n n,w.en,w.ex,p.ticker,p.op1,p.op2
      from src s join panel p using(lane,d,sid) join w using(lane,d,en,ex)""")
    q("""create temp table both_legs as with funds as (
      select d,sid,method,pos,n,ret,extra,scope,if(scope='top20',20,(n+4)//5) k
      from signals unpivot(pos for method in (cm,cg,eq,up_r,down_r)) cross join (values ('top20'),('fifth')) labels(scope))
       select method,scope,d,count(*) n_all,countif(pos<=k) k_all,
         countif(ret>=.50) jumps,countif(pos<=k and ret>=.50) jumps_top,
         fsum(if(pos<=k and ret>=.50,ret/k,0.)) selected_part,
         fsum(if(ret>=.50,ret/n,0.)) base_part,
         fsum(if(ret>=.50,(if(pos<=k,1./k,0.)-1./n)*ret,0.)) tail_diff,
         fsum(if(ret>=.50,(if(pos<=k,1./k,0.)-1./n)*(ret-.50),0.)) beyond_diff,
         fsum((if(pos<=k,1./k,0.)-1./n)*ret)+fsum((if(pos<=k,1./k,0.)-1./n)*extra) known
       from funds group by 1,2,3""")
    q("""create temp table effects as select a.*,b.net_lo,b.net_hi,b.extra_lo,b.extra_hi,b.gross
       from both_legs a join prior b on a.method=b.method and a.scope=b.scope and a.d=b.obs where b.aum=100000""")
    check(q("""select count(*),countif(abs(known-gross)>1e-10 or abs(selected_part-base_part-tail_diff)>1e-10
        or known is null or k_all<>if(scope='top20',20,(n_all+4)//5)) from effects""").fetchall()==[(6452,0)],'contributions')
    q("""create temp table picks as with quotes as (
        select 'SHARADAR:'||sid sid,d as dt,min(cmp) cmp from refq group by 1,2)
       select s.d,s.sid,s.ticker,s.en,s.ex,u.tier,u.identity_hint,u.adv20,u.days_positive,s.cg,s.n,
       s.op1,s.op2,s.ret, r.cmp cmp1,t.cmp cmp2,
       s.ret*(1./((s.n+4)//5)-1./s.n)*100/70 seat_pp,
       a.tmin buy_lo,a.tmax buy_hi,a.new_name, b.tmin next_lo,b.tmax next_hi,
       b.adv next_adv,b.target next_target,a.adv adv
       from signals s join u using(d,sid,ticker)
       join legs a on a.method='cg' and a.scope='fifth' and a.sid=s.sid and a.trade_dt=s.en
       join legs b on b.method='cg' and b.scope='fifth' and b.sid=s.sid and b.trade_dt=s.ex
       left join quotes r on s.sid=r.sid and s.en=r.dt left join quotes t on s.sid=t.sid and s.ex=t.dt
       where s.lane='long' and s.ret>=.50 and s.cg<=(s.n+4)//5""")
    check(q("""select count(*),count(distinct (d,sid)),countif(tier='low'),countif(abs(adv-adv20)>1e-5
        or abs(op2/op1-1-ret)>1e-10 or year(ex)>2020) from picks""").fetchall()==[(57,57,22,0)],'57')
    points=q("select en,ticker from picks union select ex,ticker from picks order by 1,2").fetchall()
    reports=[]
    for day in sorted(set(d for d,s in points)):
        feed='FNSQ' if str(day)<'2018-08-01' else 'CNMS'
        f=ROOT/(feed+'shvol'+day.strftime('%Y%m%d')+'.txt')
        meta,records=tape(str(day),feed,[0])
        bind(f,meta['source']['sha256'])
        bind(f.with_suffix('.json'),meta['meta'])
        for dt,s in points:
            if dt!=day:continue
            v=records.get(s)
            reports.append((dt,s,feed,v['line'] if v else None,float(v['raw'][4]) if v else None))
    q("create temp table prints(dt date,sym varchar,feed varchar,line int,vol double)")
    db.executemany("insert into prints values(?,?,?,?,?)",reports)
    q("""create temp table detail as select p.*,a.feed feed1,a.line line1,a.vol print1,b.feed feed2,b.line line2,b.vol print2,
       cmp1 in (1,2) and cmp2 in (1,2) ref_ok,
       buy_lo*100000>adv*.01 or next_lo*100000>next_adv*.01 as pressure100k
       from picks p join prints a on a.dt=p.en and a.sym=p.ticker join prints b on b.dt=p.ex and b.sym=p.ticker""")
    q("""create temp table result as select method,scope,count(*) periods,sum(jumps_top) jumps_top,sum(jumps) jumps,
       avg(selected_part)*100 selected_pp,avg(base_part)*100 base_pp,avg(tail_diff)*100 tail_pp,
       avg(net_lo)*100 net_lo_pp,avg(net_hi)*100 net_hi_pp,
       avg(net_lo-beyond_diff)*100 cap_lo_pp,avg(net_hi-beyond_diff)*100 cap_hi_pp,
       avg(net_lo-tail_diff)*100 rest_lo_pp,avg(net_hi-tail_diff)*100 rest_hi_pp
       from effects group by 1,2""")
    for t,n in [('result','分解汇总'),('effects','逐期分解'),('detail','毛利组大涨席位')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(n+'.csv'))])
    check(q("select count(*) from detail").fetchall()==[(57,)],'detail')
    # Preserve both price levels and the return ratio for the sole same-symbol level conflict.
    bad=q("select ticker,en,ex,op1,op2,ret from detail where cmp1=3 or cmp2=3").fetchall()
    check(len(bad)==1 and bad[0][0]=='CELH','quote divergence')
    sym,en,ex,o1,o2,r=bad[0]
    refs=inventory()
    pins[str(LEDGER)]=sha(LEDGER)
    prices={}
    for mode in MODES:
        p=BRANCH/'raw/kibot'/mode/(sym+'.csv')
        bind(p,refs[mode][sym]['sha256'])
        quotes={}
        with p.open() as f:
            for rec in csv.reader(f):
                if rec[0] in [en.strftime('%m/%d/%Y'),ex.strftime('%m/%d/%Y')]:
                    quotes[rec[0]]=float(rec[1])
                if len(quotes)==2:break
        x,y=quotes[en.strftime('%m/%d/%Y')],quotes[ex.strftime('%m/%d/%Y')]
        prices[mode]=[x,y,y/x-1]
    return pins,dict(trades=len(points),days=len(set(x[0] for x in points)),celh=[o1,o2,r],kibot=prices,
      metrics=q("""select tier,count(*),sum(seat_pp),countif(ref_ok),countif(print1>0 and print2>0),
         countif(pressure100k),countif(new_name),sum(seat_pp) filter(not ref_ok)
         from detail group by 1 order by 1""").fetchall())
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

