from center import O,sha,read
from normalize import connect
from show_issuer_history_v321 import BASE,H,PANEL,DEST,attach,RESULT
from verify_fy_replay_v321 import INPUT,AUDIT
from history_members_v321 import RANKS
from outcome_scope_v321 import CHANGE,LAST
from verify_venue_sensitivity_v321 import REPORT as VEN
from history_members_v321 import PROTOCOL
from verify_venue_sensitivity_v321 import AUDIT as VA
from pathlib import Path
from trial_v32 import task_check,bind,record,csvfile
from center import guard,M,write,check,external_output_lock
from preregister_v31 import validate
from tempfile import TemporaryDirectory
from time import perf_counter
CODE=Path(__file__).resolve()
OUT=INPUT.parent/('历史覆盖分层-'+sha(CODE)[:12])
REPORT=OUT/'核查.json'
METAS={
    H:'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',
    PANEL:'4d2cc499335bfd0c168d72c271ec2d0afad161b985b45ac522108c7d33a349f3',
    RESULT:'f6f6e199d3a6f329ec9ef15219b1dc2ddc2ea40a453f4d580e4f0b09e01a5972',
    RANKS:'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd',
    INPUT:'9a6831f01673f65c61c42c076399372b6a8f34436996a7c8d7b9ababf3c49df1',
    AUDIT:'c2d1a7fbec62392db8519b7d8ffbc92564fcd930e00083b14084c6eb3488794a',
    LAST:'6f203ad432a00ba000fb084e26eb9208de6dd5eab75c63fa72461eeabc566b1c',
    CHANGE:'04d31a4c9cdf2b279bf1a53b7a893b1f3b3d384180181fc7971a049f81c6a44e',
    VEN:'2bdda67c085ce4bdd5668340d955e4f811ccbdb9e7c54f2f0b34b4904ede2ed4',
    VA:'f75078839e4a76989bb86e1065cf6723a273386766165ab16aeb5c2b7a55229c',
    PROTOCOL:'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9',
}
RAW={"tickers":"0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8","actions":"d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254","descriptions":"f0f575bfe36eae62e11721e28d998bec79953cc637136e0afe67d000020999e6","daily":"6dbb90cc74fa9a2d7181211c41aefe0d001a68fa126d34df55f06e60ed761ca9"}

def sources(db):
    task_check()
    trace={}
    for meta,h in METAS.items():
        bind(meta,h,trace)
        doc=read(meta)
        check(not any(doc.get(f) for f in ('formal','returns_read','labels_released','authority_to_open')),meta.name)
    def part(meta,key):
        return bind(meta.parent/key,read(meta)['files'][key],trace)
    validate(read(Path(part(PROTOCOL,'五榜验证规则.json'))))
    check(read(PROTOCOL)['authority_to_open'] is False,'sealed')
    for key,h in RAW.items():
        p=O/'02_标准化数据'/key/'20261213-r1/manifest.json'
        bind(p,h,trace)
        if key!='daily':
            db.read_parquet([bind(Path(f),v,trace) for f,v in read(p)['files'].items()]).create_view(key)
        else:daily=read(p)['files']
    db.read_csv(part(H,'池外待核.csv'),all_varchar=True).create_view('outside0')
    db.read_parquet(part(RESULT,'patch.parquet')).create_view('identity_patch')
    db.read_parquet([part(p,'重排全池.parquet') for p in (LAST,CHANGE)]).create_view('overrides0')
    db.read_parquet(part(RANKS,'月末全榜.parquet')).create_view('ann')
    db.read_parquet(part(INPUT,'月末全榜.parquet')).create_view('recheck')
    db.read_parquet(part(VEN,'敏感性全池.parquet')).create_view('alt')
    q=db.execute
    check(q("""select count(*) from descriptions where indicator='marketcap' and "table"='daily'
        and unittype='USD millions'""").fetchall()==[(1,)],'units')
    q("""create temp table members0 as with events as
         (select ticker,countif(action='listed') nl,min(date::date) filter(action='listed') listed,
         countif(action='delisted') nd,min(date::date) filter(action='delisted') ended from actions
         where action in ('listed','delisted') group by ticker)
         select 'SHARADAR:'||permaticker sid,ticker,coalesce(nullif(sector,''),'UNKNOWN') sector,
           coalesce(nullif(isdelisted,''),'UNKNOWN') delist,firstpricedate::date start_d,lastpricedate::date last_d,
           if(nl=1,listed,null) listed,if(nd=1,ended,null) ended from tickers left join events using(ticker) where "table"='stocks'""")
    check(q("select count(*)=count(distinct sid) and count(*)=count(distinct ticker) from members0").fetchall()==[(True,)],'map')
    check(q("select count(*),count(distinct (d,sid)) from overrides0").fetchall()==[(86289,86289)],'override sizes')
    check(q('select count(*),count(distinct (频率,信号日,永久ID)) from outside0').fetchall()==[(1919,1919)],'outside')
    return trace,daily
def yr(db,y,trace,daily):
    def part(meta,key):
        return bind(meta.parent/key,read(meta)['files'][key],trace)
    meta=BASE/y/'核对.json'
    bind(meta,read(H)['parts'][y],trace)
    part(meta,'每日诊断.parquet')
    part(PANEL,y+'每日.parquet')
    attach(db,'short',[y])
    pieces=[bind(Path(f),h,trace) for f,h in daily.items() if '/year='+y+'/' in f]
    check(pieces,'daily year')
    db.read_parquet(pieces).create_view('size0',replace=True)
    q=db.execute
    q("set timezone='UTC'")
    q("""create or replace temp table raw_d as select
        'short' lane,b.d,b.sid,b.ticker_hint,
        if(o.sid is null,b.up_rank,o.rise) up_r,if(o.sid is null,b.down_rank,o.fall) down_r,
        coalesce(o.issue,b.hold_issue,b.roc_gap,b.pool_gap,'UNCLASSIFIED') gap_s,
        false outlier from board b left join overrides0 o using(d,sid)""")
    check(not q("""select 1 from board b join overrides0 o using(d,sid)
        where b.up_rank is distinct from o.up_rank or b.down_rank is distinct from o.down_rank
        or b.ticker_hint!=o.ticker_hint limit 1""").fetchall(),'override deps')
    q("""create or replace temp table raw_m as select 'long' lane,a.d,a.sid,a.ticker_hint,
        a.m_rank m,a.g_rank g,a.cm_rank cm,a.cg_rank cg,a.eq_rank eq,
        z.g_rank fy_g,z.eq_rank fy_eq,coalesce(a.hold_issue,a.pool_gap,a.mom_gap,'UNCLASSIFIED') gap_m,
        coalesce(a.hold_issue,a.pool_gap,a.status,'UNCLASSIFIED') gap_g,false outlier
        from ann a join recheck z using(d,sid,ticker_hint) where left(a.d,4)=?""",[y])
    q("""create or replace temp table snap as with inputs as
        (select * from raw_d union all by name select * from raw_m union all by name
         select 频率 lane,信号日 d,永久ID sid,true outlier from outside0 where left(信号日,4)=?),
        px as (select ticker,date,count(*) n,min(try_cast(marketcap as decimal(24,6))) cap,max(try_cast(lastupdated as date)) updated
            from size0 group by ticker,date)
        select b.*,v.ticker,v.sector,v.delist,v.listed,v.ended,v.start_d,v.last_d,
           case when v.sid is null then 'NO_MASTER' when b.ticker_hint<>v.ticker then 'TICKER_CONFLICT'
            when b.outlier then 'OUTSIDE' when b.d::date<v.start_d then 'BEFORE_FIRST'
            when b.d::date>v.last_d then 'AFTER_LAST' else 'IN_RANGE' end span,
           if(px.n=1,px.cap,null) cap_m,px.n cap_rows,px.updated cap_updated,
           case when v.listed is null then 'UNCONFIRMED' when v.listed>b.d::date then 'PRE_LISTING'
            when v.listed+interval 1 year>b.d::date then 'UNDER_1Y'
            when v.listed+interval 3 year>b.d::date then '1_TO_3Y'
            when v.listed+interval 10 year>b.d::date then '3_TO_10Y' else '10Y_PLUS' end age,
           case when px.n is null then 'NO_ROW' when px.n>1 then 'DUPLICATE'
            when px.cap is null or px.cap<=0 then 'NONPOSITIVE_OR_EMPTY' when px.cap<300 then 'LT_300M'
            when px.cap<2000 then '300M_TO_2B' when px.cap<10000 then '2B_TO_10B' else 'GE_10B' end cap_band,
           if(a.sid is null,b.up_r,a.h) venue_up,if(a.sid is null,b.down_r,a.l) venue_down,
           a.flag venue_status,a.a orig_up,a.b0 orig_down
        from inputs b left join members0 v on b.sid=v.sid
        left join px on v.ticker=px.ticker and b.ticker_hint=v.ticker and px.date=b.d and b.d::date between v.start_d and v.last_d
        left join alt a on a.lane='short' and b.lane='short' and b.d=a.d and b.sid=a.sid""",[y])
    check(not q("""select 1 from snap where not outlier and (
       (up_r is null)<>(down_r is null) or (eq is null)<>(m is null or g is null)
       or (eq is null)<>(cm is null) or (eq is null)<>(cg is null)
       or (venue_status is not null and (up_r is distinct from orig_up or down_r is distinct from orig_down))) limit 1""").fetchall(),'rank mask')
    counts=q("""select lane,count(*),count(distinct d),countif(outlier),count(m),count(g),count(eq),count(fy_eq),
       count(up_r),count(venue_up),countif(span!='IN_RANGE' and not outlier),countif((m is not null or g is not null or up_r is not null)
       and span!='IN_RANGE') from snap group by lane order by 1""").fetchall()
    check(q("select count(*)=count(distinct (lane,d,sid)) from snap").fetchall()==[(True,)],'duplicated keys')
    check(q("""select count(*)=(select count(*) from board)+(select count(*) from ann where left(d,4)=?)
        from snap where not outlier""",[y]).fetchall()==[(True,)],'keys')
    return [list(r) for r in counts]
def build():
    guard(OUT,8<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        trace,daily=sources(db)
        OUT.mkdir(exist_ok=True)
        sub={}
        for y in map(str,range(2015,2026)):
            start=perf_counter()
            f=OUT/y/'证据.json'
            if not f.exists():
                pins={}
                with TemporaryDirectory(dir=OUT) as tmp:
                    td=Path(tmp)
                    counts=yr(db,y,pins,daily)
                    path=td/'分层.parquet'
                    db.execute("copy (select * from snap order by lane,d,sid) to ? (format parquet,compression zstd)",[str(path)])
                    doc=dict(year=y,code=sha(CODE),pins=pins,counts=counts,digest=sha(path),formal=False,returns_read=False)
                    write(td/f.name,doc)
                    td.rename(f.parent)
            data=read(f)
            check(data['code']==sha(CODE) and data['year']==y and not data['returns_read'] and
                data['digest']==sha(f.parent/'分层.parquet') and all(sha(Path(p))==h for p,h in data['pins'].items()),'part')
            sub[y]=sha(f)
            print(y,data['counts'],round(perf_counter()-start,2),flush=True)
        doc=dict(pins=trace,code=sha(CODE),grade='C',formal=False,returns_read=False,parts=sub,scope='后验覆盖诊断。既有排名固定，原年报分支、财年对照、场所对照分别保留。行业与退市标记为快照，不作历史特征。日市值与上市日期仅辅助，未校准可用时间。')
        if not REPORT.exists():write(REPORT,doc)
        check(doc==read(REPORT),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT))
if __name__=='__main__':build()
