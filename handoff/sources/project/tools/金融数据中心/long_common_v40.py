"""Long common pool for explanation only. Metadata from later vintages is never a signal."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,inputs
from coverage_layers_v321 import METAS,RANKS
from zero_cap_v321 import SOURCE
from liquidity_v40 import OUT as L
from verify_returns_v40 import X
CODE=Path(__file__).resolve()
OUT=X/('长线同池证据-'+sha(CODE)[:12])

def assemble(db,td):
    pins=inputs(db)
    db.fetchall()
    def pin(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    pin(L/'复验.json','f83f907b44cef3cd7e728e89fe00188033d6f5a9a6ad206f30c82783eb4b69ab')
    db.read_csv(pin(L/'逐期分层.csv',read(L/'复验.json')['files']['逐期分层.csv'])).create_view('orig')
    pin(RANKS,METAS[RANKS])
    db.read_parquet(pin(RANKS.parent/'月末全榜.parquet',read(RANKS)['files']['月末全榜.parquet'])).create_view('signals')
    pin(SOURCE,'7d94dc2ca4b96cf054bcda6b13e89ce512b1fb40d8b59f47169f8cbc2793b717')
    files=[]
    for y in map(str,range(2015,2021)):
        p=SOURCE.parent/y/'证据.json'
        pin(p,read(SOURCE)['parts'][y])
        check(not read(p)['returns_read'],'labels')
        files.append(pin(p.parent/'分层.parquet',read(p)['digest']))
    db.read_parquet(files).create_view('layers')
    q=db.execute
    q("""create temp table clocks as
       with ds as (select distinct date::date dt from stocks),
       clk as (select dt, lag(dt,19) over(order by dt) start0 from ds)
       select d,cutoff,entry,endpoint,scored_n,start0,dt from w join clk on cutoff::date=dt where lane='long'""")
    check(q('select count(*),countif(dt<>d or start0 is null or cutoff>=entry or entry>=endpoint) from clocks').fetchall()==[(70,0)],'clock')
    # Explicit 20-date join with fixed precision. No retrospective price or volume screen.
    q("""create temp table trail as select p.d,p.sid,p.ticker,count(distinct s.date) bars,
       count(*) n_rows,min(s.date::date) first_dt,max(s.date::date) last_dt,
       countif(s.volume::double>0) days_positive,
       sum(s.volume::decimal(18,6)*s.close::decimal(20,8))/20 adv20
       from pool p join clocks w using(d) join stocks s on p.ticker=s.ticker
        and s.date::date between w.start0 and w.dt where p.lane='long' group by 1,2,3""")
    q("""create temp table evidence as select p.d,p.sid,p.ticker,p.cm,p.cg,p.eq,
          w.cutoff,w.entry,w.endpoint,w.scored_n,t.first_dt,t.last_dt,t.bars,t.n_rows,t.days_positive,t.adv20,
          if(t.adv20>=500000,'higher','low') tier,s.cik,s.accession,s.accepted,s.identity_hint,
          s.post_update as vendor_post_update_flag,s.anchor,z.sector as sector_snapshot,z.cap_m,z.cap_band,z.cap_updated,
          z.cap_updated::date<=p.d cap_update_by_signal, s.cutoff=w.cutoff clock_match,
          s.cm_rank=p.cm and s.cg_rank=p.cg and s.eq_rank=p.eq and z.cm=p.cm and z.cg=p.cg and z.eq=p.eq ranks_match
        from pool p join clocks w using(d) join trail t using(d,sid,ticker)
        join signals s on p.sid=s.sid and p.ticker=s.ticker_hint and p.d=s.d::date
        join layers z on p.sid=z.sid and p.ticker=z.ticker and z.d::date=p.d and z.lane=p.lane where p.lane='long'""")
    check(q("""select count(*),count(distinct(d,sid)),countif((clock_match and ranks_match and accepted<=cutoff
        and anchor<=cutoff and last_dt=d and bars=20 and n_rows=20 and adv20>0 and cap_m>0) is not true)
        from evidence""").fetchall()==[(27698,27698,0)],'common pool')
    check(not q("""with g as (select method,d,tier,scope,count(*) n,countif(pos<=if(scope='top20',20,ceil(scored_n/5))) k
      from (select * from evidence unpivot(pos for method in (cm,cg,eq))) cross join
      (values ('top20'),('fifth')) v(scope) group by 1,2,3,4)
      select 1 from g full join (select * from orig where method in ('cm','cg','eq')) using(method,d,tier,scope)
      where n is distinct from pool_n or k is distinct from selected limit 1""").fetchall(),'prior tier counts')
    q("copy (select * from evidence order by d,sid) to ? (format parquet,compression zstd)",[str(td/'同池键与证据.parquet')])
    q("""copy (select d,tier,count(*) n,countif(days_positive=20) all_days_positive,
       countif(identity_hint='LAST_VENUE_ONLY') last_venue_only,countif(identity_hint='CHANGE_PAIR') change_pair,
       countif(accepted<=cutoff) filing_by_cutoff,countif(vendor_post_update_flag) later_update_flag,
       countif(cap_update_by_signal) cap_update_by_signal,countif(sector_snapshot<>'UNKNOWN') sector_snapshot
       from evidence group by d,tier order by d,tier) to ? (format csv,header)""",[str(td/'月份与分组.csv')])
    stats=q("""select tier,count(*),countif(days_positive=20),countif(identity_hint='LAST_VENUE_ONLY'),
      countif(identity_hint='CHANGE_PAIR'),countif(accepted<=cutoff),countif(vendor_post_update_flag),
      countif(cap_update_by_signal) from evidence group by 1 order by 1""").fetchall()
    return pins,stats

if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=assemble(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                    note='只读开发段同池证据，无收益。可按 d、sid、ticker 对照冻结名次与成交额组。行业仅最新快照，市值更新日不证明实际可用时间，身份提示不等于历史交易所资格。不得用晚更新标志或快照重选。',
                    files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

