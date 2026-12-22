"""Read only frozen development keys. Price diagnostics never confer eligibility."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M, O, ROOT, V, guard, external_output_lock, sha, check, read, write, now
from normalize import connect

CODE = Path(__file__).resolve()
OUT = M/'V4.0五榜收益'
F = M/'V3.2独立收益标签/ed33ce4d8ab6fc5f/开发段名单冻结-fc839e58b27e'
R = M/'V3.1独立收益标签/五榜预注册-r1'
PINS = {'stocks':'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
        'tickers':'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',
        'actions':'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254'}
METHODS = dict(cm='动量',cg='毛利资产比',eq='等权组合',up_r='追涨',down_r='反转')

def inputs(db):
    hashes={}
    def bind(p,h):
        check(sha(p)==h,str(p))
        hashes[str(p)]=h
        return str(p)
    cfg=CODE.with_name('V4.0任务.json')
    conf=read(cfg)
    for p in (cfg,M/cfg.name):
        bind(p,'a8fb72c398ce9294b27a70d26924d55fc3a1ed44ec21255d2bacd0fb82a5d0b6')
    for p in (CODE.parent,M):
        bind(p/'V4.0执行手册.md',conf['manual'])
    bind(M/'V3.2任务.json',conf['prior'])
    for p,h in [(F/'开封前核对.json',conf['freeze']),(R/'预注册回执.json',conf['registration'])]:
        bind(p,h)
        for name,digest in read(p)['files'].items():
            bind(p.parent/name,digest)
    q=db.execute
    q("set timezone='America/New_York'")
    db.read_csv(str(F/'开发段日期与分母.csv')).create_view('windows0')
    q("""create temp table w as select lane,d,cutoff,entry,endpoint,entry::date en,endpoint::date ex,
         observed,scored_n from windows0 where horizon=1""")
    check(q("""select lane,count(*),count(distinct d),sum(observed),sum(scored_n),
        countif((d>=date '2015-01-01' and d<=cutoff::date and cutoff<entry and entry<endpoint
        and ex<=date '2020-12-31') is not true) from w group by lane order by lane""").fetchall()
        ==[('long',70,70,166408,27698,0),('short',1508,1508,3589461,2462365,0)],'scope')
    db.read_parquet(str(F/'开发段固定名单.parquet')).create_view('frozen')
    check(not q("""select w.lane,w.d from w left join frozen f using(lane,d) group by w.lane,w.d
       having count(f.sid)<>count(distinct f.sid) or countif(f.scored)<>max(w.scored_n)
       or countif(not outlier)<>max(w.observed) or countif(f.scored and outlier)>0""").fetchall(),'key counts')
    for k,h in PINS.items():
        p=O/'02_标准化数据'/k/V/'manifest.json'
        bind(p,h)
        files=[bind(Path(path),digest) for path,digest in read(p)['files'].items()
               if k=='tickers' or any('/year='+str(y)+'/' in path for y in conf['years'])]
        check(len(files)==(1 if k=='tickers' else 6),k)
        db.read_parquet(files,hive_partitioning=False).create_view(k)
    q("""create temp table ids as select 'SHARADAR:'||permaticker as sid,ticker from tickers where "table"='stocks'""")
    check(q('select count(*),count(distinct sid),count(distinct ticker) from ids').fetchone()==(21092,)*3,'ids')
    q("""create temp table pool as select f.lane,f.d,f.sid,f.ticker,w.en,w.ex,cm,cg,eq,up_r,down_r,
        i.ticker is not null identity_ok from frozen f join w using(lane,d)
        left join ids i using(sid,ticker) where scored""")
    print('identity exceptions',q('select countif(not identity_ok) from pool').fetchone(),flush=True)
    return hashes

def price_panel(db,td):
    q=db.execute
    q("""create temp table prices as
      with src as (select ticker,date::date dt,try_cast(open as double) op,try_cast(volume as double) vol,
        try_cast(low as double) lo,try_cast(high as double) hi from stocks)
      select ticker,dt,op,vol,case when not coalesce(isfinite(op) and op>0 and isfinite(hi) and isfinite(lo)
        and lo>0 and lo<=op and op<=hi,false) then 'PRICE'
        when not coalesce(isfinite(vol) and vol>0,false) then 'VOLUME' else 'OK' end state
      from src semi join (select en dt from w union select ex dt from w) using(dt)""")
    q("""create temp table events as
        select ticker,date::date dt,action from actions
        union all select contraticker,date::date,'other:'||action from actions
        where contraticker is not null and contraticker<>ticker and contraticker<>''""")
    q("""create temp table flags as
        select p.lane,p.d,p.sid,string_agg(distinct action,',' order by action) as events,
          bool_or(action not in ('dividend','split','relation','acquisitionof')) as unresolved,
          bool_or(action='dividend' and dt>en) as dividend
        from pool p join events e on e.ticker=p.ticker and e.dt>p.d and e.dt<=p.ex
        group by p.lane,p.d,p.sid""")
    q("""create temp table panel as
       with base as (select p.*,a.op op1,b.op op2,a.vol vol1,b.vol vol2,a.state state1,b.state state2,
            flags.events,coalesce(dividend,false) div_due,coalesce(unresolved,false) hold_event,
            case when not identity_ok then 'IDENTITY'
              when a.state is distinct from 'OK' then 'ENTRY_'||coalesce(a.state,'ABSENT')
              when b.state is distinct from 'OK' then 'EXIT_'||coalesce(b.state,'ABSENT')
              when unresolved then 'EVENT' else 'OK' end status
          from pool p left join prices a on p.ticker=a.ticker and p.en=a.dt
          left join prices b on p.ticker=b.ticker and p.ex=b.dt
          left join flags on p.lane=flags.lane and p.d=flags.d and p.sid=flags.sid)
       select *,case when status='OK' then op2/op1-1 end price_r from base""")
    check(q("select count(*),count(distinct (lane,d,sid)) from panel").fetchone()==(2490063,)*2,'panel')
    q("copy (select * from panel order by lane,d,sid) to ? (format parquet,compression zstd)",[str(td/'同池逐股.parquet')])
    print(q('select lane,status,count(*),countif(least(cm,cg,eq,up_r,down_r)<=20) from panel group by all order by 1,2').fetchall(),flush=True)

def compare(db,td):
    q=db.execute
    q("""create temp table seats as select lane,d,sid,ticker,en,ex,method,pos,op1,op2,events,status,price_r,div_due
        from panel unpivot(pos for method in (cm,cg,eq,up_r,down_r)) where pos<=20""")
    check(q('select count(*),count(distinct(d,method,pos)) from seats').fetchone()==(64520,64520),'seats')
    q("""create temp table periods as
        with bm as (select lane,d,count(*) pool_n,count(price_r) covered,sum(price_r)/count(*) base_part,
          countif(div_due) pool_div from panel group by lane,d),
        sel as (select lane,d,method,count(*) n,count(price_r) priced,sum(price_r)/20 top_part,
          countif(div_due) top_div from seats group by lane,d,method),
        base as (select w.*,method,n,priced,top_div,pool_n,covered,pool_div,top_part,base_part,
        case when priced=20 then top_part end top_price,
        case when covered=pool_n then base_part end pool_price,
        top_part-base_part contribution_diff,
        (20-priced)*(1.0/20-1.0/pool_n)+(pool_n-covered-20+priced)*1.0/pool_n missing_exposure
        from w join bm using(lane,d) join sel using(lane,d))
        select *,top_price-pool_price paired_excess,
          row_number() over(partition by method order by d) seq,
          count(*) over(partition by method) periods_n from base""")
    check(q('select count(*),countif(n<>20 or scored_n<>pool_n or priced=0 or covered=0) from periods').fetchone()==(3226,0),'counts')
    for tbl,order,name in [('seats','method,d,pos','前20逐股'),('periods','method,d','逐期对照')]:
        q(f"copy (select * from {tbl} order by {order}) to ? (format csv,header)",[str(td/(name+'.csv'))])
    q("""create temp table stats as
       select method,segment,count(*) periods,sum(observed) eligible,sum(pool_n) pooled,sum(covered) pool_known,
          sum(priced) known,sum(n) seats,sum(top_div) dividends,
          avg(top_part) known_top,avg(base_part) known_base,avg(contribution_diff) known_diff,
          count(top_price) top_complete,avg(top_price) avg_complete_top,
          count(paired_excess) pairs,avg(paired_excess) paired_diff,avg((paired_excess>0)::int) paired_win,
          avg((contribution_diff>0)::int) positive_diff_share,
          avg(missing_exposure) gap_sensitivity,min(top_price) worst_complete,
          stddev_samp(top_price) top_std
       from (select *,unnest(['全段',year(d)::varchar,if(seq<=periods_n/2,'前半','后半')]) segment from periods)
       group by method,segment""")
    q("copy (select * from stats order by method,segment) to ? (format csv,header)",[str(td/'分段对照.csv')])
    q("""copy (select lane,status,events,count(*) records,countif(least(cm,cg,eq,up_r,down_r)<=20) leaders
        from panel where status<>'OK' group by all order by leaders desc,records desc) to ? (format csv,header)""",[str(td/'缺口分流.csv')])
    print(q("select method,known,seats,known_top,known_base,known_diff,top_complete,avg_complete_top,pairs,paired_diff,paired_win,gap_sensitivity from stats where segment='全段'").fetchall(),flush=True)

def main():
    guard(OUT,6<<30)
    code=sha(CODE)
    target=OUT/code[:16]
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=inputs(db)
        if not target.exists():
            OUT.mkdir(exist_ok=True)
            with TemporaryDirectory(dir=OUT) as tmp:
                td=Path(tmp)
                price_panel(db,td)
                compare(db,td)
                check(sha(CODE)==code,'source changed')
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'运行回执.json',dict(created=now(),pins=pins,script=code,version='V4.0',
                   grade='C',years=[2015,2020],formal=False,development_prices_read=True,
                   total_return_verified=False,files={p.name:sha(p) for p in td.iterdir()}))
                guard(target)
                td.rename(target)
        doc=read(target/'运行回执.json')
        check(doc['pins']==pins and doc['script']==code and all(sha(target/k)==v for k,v in doc['files'].items()),'readback')
        print(target,sha(target/'运行回执.json'))
if __name__=='__main__':
    main()
