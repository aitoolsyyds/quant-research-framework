"""Rebuild coverage totals and link last-day flags only to sealed key existence, never prices or outcomes."""
import json
from zero_cap_v321 import layers,SOURCE,BASE,M,O,Path,sha,read,write,guard,check,bind,task_check,record,connect,external_output_lock,TemporaryDirectory
from check_adtx_v321 import REPORT as STOCK
from coverage_layers_v321 import INPUT,RANKS,RESULT,PANEL,H,LAST,CHANGE,VEN
from outcome_scope_v321 import QUEUE
CODE=Path(__file__).resolve()
OUT=SOURCE.parent/('独立核对-'+sha(CODE)[:12])
REPORT=OUT/'分层复核.json'
def verify(db,td):
    pins={}
    layers(db,pins)
    bind(STOCK,'247cdde387551364cf59561d81e4e75ea8f9e5318698a19dca7999a14f562f3e',pins)
    bind(QUEUE,'05fcb38148ee0e99df2a8d67fb758522fe46712792de962a736d880b6bf105cb',pins)
    docs=[]
    for y,ref in read(QUEUE)['parts'].items():
        p=Path(ref['path'])
        bind(p,ref['digest'],pins)
        check(not read(p)['returns_read'],'sealed')
        docs.append(bind(p.parent/'links.parquet',read(p)['links'],pins))
    db.read_parquet(docs).create_view('gaps')
    def parts(m,names,alias):
        db.read_parquet([bind(m.parent/k,read(m)['files'][k],pins) for k in names]).create_view(alias)
    parts(RANKS,['月末全榜.parquet'],'ann')
    parts(INPUT,['月末全榜.parquet'],'fy')
    parts(RESULT,['patch.parquet'],'patch')
    parts(PANEL,[y+'每日.parquet' for y in read(H)['parts']],'regular')
    parts(VEN,['敏感性全池.parquet'],'v')
    db.read_parquet([bind(m.parent/'重排全池.parquet',read(m)['files']['重排全池.parquet'],pins) for m in [LAST,CHANGE]]).create_view('adjust')
    q=db.execute
    q("set timezone='America/New_York'")
    q("create temp view core as select * from layers where not outlier")
    for n in ['tickers','actions','daily']:
        paths=list(read(O/'02_标准化数据'/n/'20261213-r1/manifest.json')['files'])
        db.read_parquet([p for p in paths if p in pins]).create_view(n)
    # Reconstruct every daily rank from the latest matching layer, independent of date anti-joins.
    for y in read(H)['parts']:
        q("""create or replace temp table prior as select d,sid,up_rank,down_rank,1 rev from regular where d[:4]=?
            union all select d,sid,up_rank,down_rank,2 from patch where d[:4]=? and freq='short'
            union all select d,sid,rise,fall,3 from adjust where d[:4]=?""",[y]*3)
        check(not q("""with pick as (select * from prior qualify row_number() over(partition by d,sid order by rev desc)=1)
            select 1 from pick full join (select d,sid,up_r,down_r from core where lane='short' and d[:4]=?) k using(d,sid)
            where k.sid is null or pick.sid is null or pick.up_rank is distinct from up_r or pick.down_rank is distinct from down_r limit 1""",[y]).fetchall(),'rank overlay '+y)
        check(not q("""with items as (select d,ticker,cap_m,cap_rows,cap_updated from core where span='IN_RANGE' and d[:4]=?)
          select 1 from items t left join daily a on a.ticker=t.ticker and a.date=t.d
          where (a.ticker is null)<>(t.cap_rows is null) or t.cap_m is distinct from try_cast(a.marketcap as decimal(24,6))
          or cap_updated is distinct from try_cast(a.lastupdated as date) limit 1""",[y]).fetchall(),'size '+y)
    check(q("""select count(*),countif(a.m_rank is distinct from l.m or a.g_rank is distinct from l.g
        or a.cm_rank is distinct from l.cm or a.cg_rank is distinct from l.cg or a.eq_rank is distinct from l.eq
        or b.g_rank is distinct from l.fy_g or b.eq_rank is distinct from l.fy_eq)
        from core l join ann a using(d,sid) join fy b using(d,sid) where lane='long'""").fetchall()==[(346942,0)],'monthly')
    check(q("""select count(*),countif(k.venue_up is distinct from v.h or k.venue_down is distinct from v.l)
       from core k join v using(lane,d,sid) where lane='short'""").fetchall()==[(831035,0)],'venue')
    check(not q("""with attrs as (select distinct sid,ticker,delist,sector,listed,ended,start_d,last_d from core)
        select 1 from attrs k left join tickers t on t.permaticker=k.sid[10:] and t."table"='stocks'
        left join actions a on a.ticker=t.ticker and a.action='listed'
        left join actions b on b.ticker=t.ticker and b.action='delisted'
        where t.ticker is distinct from k.ticker or t.isdelisted is distinct from k.delist
        or (t.ticker is not null and coalesce(nullif(t.sector,''),'UNKNOWN')<>k.sector)
        or k.listed is distinct from a.date::date or k.ended is distinct from b.date::date
        or k.start_d is distinct from t.firstpricedate::date or k.last_d is distinct from t.lastpricedate::date limit 1""").fetchall(),'mapping')
    q("""create temp table clocks as select l.lane,l.d,l.sid,s.asof_day::date eval_d,s.cutoff from core l
       join history0 s using(d,sid) where lane='short'
       union all select 'long',d,sid,d::date,cutoff from ann""")
    check(q("""select count(*),countif(eval_d<>cutoff::date or (lane='short' and d::date>=eval_d))
        from clocks""").fetchall()==[(7612689,0)],'evaluation')
    q("""create temp table exceptions as select k.*,c.eval_d,c.cutoff from core k join clocks c using(lane,d,sid)
      where k.span!='IN_RANGE' or c.eval_d>=k.ended or c.eval_d<k.listed""")
    issues=q("""select span,count(*),countif(eval_d=listed),countif(eval_d=ended),count(up_r),count(m),count(g),count(eq)
        from exceptions group by 1 order by 1""").fetchall()
    check(not q("""select 1 from exceptions where (span='BEFORE_FIRST' and (eval_d<>listed or listed<>start_d))
        or (span='NO_MASTER' and sid!='SHARADAR:636144') or (span!='IN_RANGE' and
        coalesce(up_r,down_r,venue_up,venue_down,m,g,eq,fy_eq) is not null) limit 1""").fetchall(),'listing')
    q("""create temp table near_end as select lane,d,sid,ticker,eval_d,ended,m,g,cm,cg,eq,up_r,down_r,venue_up,venue_down,fy_eq,
        coalesce(eq,up_r) is not null required
        from exceptions where eval_d=ended""")
    q("""create temp table link as select n.*,e.horizon,e.t1,e.k1,e.cohort,e.reason from near_end n
       left join (select freq,signal_day,sid,horizon,t1,k1,cohort,reason from gaps where ver in ('年报直核','日线')) e
       on n.lane=e.freq and n.sid='SHARADAR:'||e.sid and n.d::date=e.signal_day""")
    keys=q("""select lane,coalesce(k1,'NOT_IN_EXCEPTION_INDEX'),count(*),countif(up_r<=20),countif(down_r<=20),
       countif(cm<=20),countif(cg<=20),countif(eq<=20),countif(t1>ended)
       from link where required and (horizon is null or horizon=1) group by 1,2 order by 1,2""").fetchall()
    links=q("""select lane,horizon,count(*),countif(k1='ABSENT'),countif(t1>ended)
       from link where required group by 1,2 order by 1,2""").fetchall()
    totals=q("""select lane,count(*),count(distinct d),count(m),count(g),count(eq),count(up_r),count(venue_up),count(fy_eq),
      countif(age='UNCONFIRMED'),countif(cap_updated>d::date),countif(cap_m>0) from core group by 1 order by 1""").fetchall()
    check([list(r[:9]) for r in totals]==[['long',346942,132,177815,89716,54732,0,0,56699],
        ['short',7265747,2766,0,0,0,5120067,5119704,0]],'totals')
    check(not q("""select 1 from layers where outlier and coalesce(up_r,down_r,m,g,eq) is not null limit 1""").fetchall(),'outside')
    check(q('select count(*) from layers where outlier').fetchall()==[(1919,)],'outside count')
    for name,expr in [('时点例外','select lane,d,sid,ticker_hint,span,eval_d,listed,ended,gap_s,m,g,eq,up_r,down_r from exceptions order by d,sid,lane'),
        ('末日逐窗','select * from link order by d,sid,lane,horizon'),
        ('末日前20','select * from link where (horizon=1 or horizon is null) and least(up_r,down_r,cm,cg,eq,m,g)<=20 order by d,sid,lane'),
        ('逐年缺口',"""select d[:4] yr,lane,method,cause,count(*) n from (
           select d,lane,'动量' method,gap_m cause from core where lane='long' and m is null
           union all select d,lane,'毛利',gap_g from core where lane='long' and g is null
           union all select d,lane,'ROC',gap_s from core where lane='short' and up_r is null) group by all order by 1,2,3,5 desc,4""")]:
        q('copy ('+expr+') to ? (format csv,header)',[str(td/(name+'.csv'))])
    return pins,issues,keys,links,totals

def aggregate(db,td):
    q=db.execute
    metrics=['m','g','cm','cg','eq','up_r','down_r','fy_g','fy_eq','venue_up','venue_down']
    q("""create temp table bins as select lane,d[:4] yr,coalesce(delist,'UNKNOWN') delist,
        coalesce(sector,'UNKNOWN') sector,age,cap_band,count(*) n,"""+
        ','.join(f'count({m}) {m},countif(coalesce({m}<=20,false)) top_{m}' for m in metrics)+"""
        from core group by all""")
    sums=','.join('sum('+x+')::bigint '+x for x in ['n']+metrics+['top_'+m for m in metrics])
    sets=[]
    for dim in ['all','sector','age','cap_band','delist']:
        for yr in ["'ALL'","yr"]:
            cat="'ALL'" if dim=='all' else dim
            sets.append(f"select lane,{yr} period_key,'{dim}' attr,{cat} bucket,{sums} from bins group by all")
    q("create temp table totals as "+' union all '.join(sets))
    check(not q("""select 1 from (select lane,period_key,attr,sum(n) n,sum(eq) eq,sum(up_r) u,sum(top_eq) e,
          sum(top_up_r) ut,sum(top_down_r) dt from totals group by all) group by lane,period_key
          having count(*)<>5 or count(distinct(n,eq,u,e,ut,dt))<>1""").fetchall(),'sums')
    q("copy (select * from totals order by lane,period_key,attr,bucket) to ? (format csv,header)",[str(td/'分层汇总.csv')])
    q("""copy (select lane,yr,sector,cap_band,delist,age,n,m,g,eq,up_r,top_eq,top_up_r,top_down_r
        from bins order by 1,2,3,4,5,6) to ? (format csv,header)""",[str(td/'分层交叉.csv')])
    return q("select count(*) from totals").fetchall()[0][0]

if __name__=='__main__':
    guard(OUT,10<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=SOURCE.parent) as tmp:
        td=Path(tmp)
        pins,issues,keys,links,totals=verify(db,td)
        print(issues,keys,links,totals,flush=True)
        n=aggregate(db,td)
        doc=dict(grade='C',formal=False,returns_read=False,code=sha(CODE),pins=pins,
         totals=totals,span=issues,entry=keys,horizons=links,groups=n,files={p.name:sha(p) for p in td.iterdir()},
         scope='原观察集按键统计。全季年混合不纳入。场所与财年为各自诊断版，末日关联只核原年报交集和日线。仅查预定入场日期及有无键。未据事后退市、行业和市值筛股。')
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==json.loads(json.dumps(doc)) and all(sha(OUT/k)==h for k,h in doc['files'].items()),'readback')
        record('05',REPORT)
        print(OUT.name,sha(REPORT),n)

