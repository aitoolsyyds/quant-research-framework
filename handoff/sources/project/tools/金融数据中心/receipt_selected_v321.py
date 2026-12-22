"""Trace actual selected annual reports into two raw deliveries and check changed inputs. No turnover or payoff reads."""
from verify_receipt_bounds_v321 import PROOF,DEST
from receipt_inputs_v321 import *
from ary_publication_days_v321 import attach
from class_watch_v321 import REPORT as WATCH
from asof_evidence import load_events
from daily_indexes import path,receipt,check_file
CODE=Path(__file__).resolve()
HERE=DEST/('实际选报-'+sha(CODE)[:12])
REPORT0=HERE/'核对.json'
def inputs(db):
    pins=attach(db)
    bind(WATCH,'f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732',pins)
    bind(PROOF,'81720c17d537354028d3110f418b0dc034ecede6d1479e2ae889973ba36e81e4',pins)
    bind(PLAN,'94274bf220c231b9c71b7aca129ddf8fac5d56c23a772fbfd744f4a26d507866',pins)
    for p,h in read(PLAN)['pins'].items():bind(Path(p),h,pins)
    snap=read(WATCH)
    prior=read(PROOF)
    check(not snap['formal'] and not snap['returns_read'] and not prior['formal'],'usage')
    for n in ('old','new'):
        f=DEST/(n+'.parquet')
        db.read_parquet(bind(f,prior['files'][f.name],pins)).create_view(n+'_raw')
    for t,k in [('g','gross_profit_assets'),('e','equal_weight')]:
        f=WATCH.parent/(k+'.csv')
        db.read_csv(bind(f,snap['files'][f.name],pins),all_varchar=True).create_view(t)
    f,=[Path(k) for k in snap['pins'] if '2026-11-30-long' in k and k.endswith('输入明细.csv')]
    db.read_csv(bind(f,snap['pins'][str(f)],pins),all_varchar=True).create_view('raw')
    load_events(db)
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table current0 as select g."永久ID" sid,g."代码" ticker_hint,g."信号日" d,g."截止时间"::timestamptz cutoff,
       r."SEC申报编号" accession,r."报告期" reportperiod,r."申报日期" file_day,replace(r."毛利USD",chr(39),'') gp,
       replace(r."总资产USD",chr(39),'') assets,g."名次"::int g_rank,e."名次"::int eq_rank from g
       join e using("永久ID","信号日","代码","截止时间") join raw r using("永久ID","代码")""")
    check(q("""select count(*),count(distinct sid),count(g_rank),count(eq_rank),countif(g_rank is null and eq_rank is not null),
      countif(d<>'2026-11-30') from current0""").fetchone()==(2647,2647,746,665,0,0),'snapshot')
    q("""create temp table used as with info as (select accession,filed,report_raw,min(cik) cik,count(*) n
      from filing_events where form='10-K' and accession in (select accession from current0) group by all)
      select '07T' branch,c.*,if(i.n=1,i.cik,null) cik from current0 c left join info i on c.accession=i.accession and c.file_day=i.filed
        and c.reportperiod=i.report_raw where c.g_rank is not null
      union all select 'HISTORY',sid,ticker_hint,d,cutoff,accession,reportperiod,file_day,gp,assets,g_rank,eq_rank,cik from board where g_rank is not null""")
    return pins,prior['times']
def audit(db,times):
    q=db.execute
    for k in ('old','new'):
        q(f"""create temp table {k}_proof as select u.branch,u.sid,u.d,a.zip_row,a.code,a.cik,a.currency,a.gp,a.assets,a.lastupdated,
          ?::timestamptz as arrived,
          case when a.code is null then 'NOT_MAPPED'
            when a.cik is distinct from u.cik or length(a.cik)<>10 then 'CIK_REVIEW'
            when a.currency is distinct from 'USD' then 'UNIT_REVIEW'
            when nullif(a.gp,'') is null or nullif(a.assets,'') is null then 'FIELD_GAP'
            when try_cast(a.gp as decimal(38,6)) is distinct from u.gp::decimal(38,6) or
                 try_cast(a.assets as decimal(38,6)) is distinct from u.assets::decimal(38,6) then 'VALUE_REVIEW'
            else 'SAME' end match_state
          from used u left join {k}_raw a on a.sid=u.sid and a.reportperiod=u.reportperiod and a.file_day=u.file_day and a.dimension='ARY'""",
          [max(times[k+'_fundamentals'],times[k+'_tickers'])])
    q("""create temp table result as select u.*,o.zip_row old_row,n.zip_row new_row,
        o.code old_code,n.code new_code,o.lastupdated old_updated,n.lastupdated new_updated,o.gp old_gp,n.gp new_gp,
        o.assets old_assets,n.assets new_assets,o.arrived first_batch,n.arrived second_batch,
        o.match_state old_check,n.match_state new_check,
        o.match_state='SAME' and o.arrived<=u.cutoff and o.lastupdated<=u.d observed_by_cutoff,
        case when o.match_state<>'SAME' then 'FIRST_'||o.match_state when n.match_state<>'SAME' then 'SECOND_'||n.match_state
          when n.code<>o.code then 'CODE_CHANGE' when n.lastupdated<>o.lastupdated then 'LAST_UPDATE_CHANGE'
          else 'MATCH' end finding,false eligible from used u join old_proof o using(branch,d,sid)
          join new_proof n using(branch,d,sid)""")
    check(q("""select count(*),count(distinct (branch,d,sid)),countif(branch='HISTORY' and observed_by_cutoff),countif(eligible)
          from result""").fetchone()==(90462,90462,0,0),'annual rows')
def run():
    guard(DEST,3<<30)
    with connect() as db,TemporaryDirectory(dir=DEST) as t:
        tmp=Path(t)/'stage'
        tmp.mkdir()
        pins,times=inputs(db)
        audit(db,times)
        q=db.execute
        stats={}
        for label,sql in [('cross',"""select branch,finding,count(*),count(distinct accession),countif(g_rank<=20),
           countif(eq_rank<=20),countif(observed_by_cutoff) from result group by all order by 1,2"""),
           ('coverage',"""select branch,count(*),countif(old_check='SAME'),countif(new_check='SAME'),countif(observed_by_cutoff),
           count(eq_rank),countif(observed_by_cutoff and eq_rank is not null) from result group by all order by 1""")]:
            stats[label]=[list(t) for t in q(sql).fetchall()]
        csvfile(tmp/'年报覆盖.csv',['分支 使用记录 首包匹配 次包匹配 首包截止前已有 组合使用 组合截止前已有'.split(),*stats['coverage']])
        q("copy (select * from result order by branch,d,sid) to ? (format parquet,compression zstd)",[str(tmp/'年报逐次.parquet')])
        q("""copy (select * from result where branch='07T' or finding<>'MATCH' order by branch,d,g_rank)
           to ? (format csv,header)""",[str(tmp/'月末与历史差异.csv')])
        q("""copy (select c.d,c.sid,c.ticker_hint,c.g_rank,c.eq_rank,r.accession,r.file_day,r.reportperiod,r.old_row,r.new_row,
           r.old_check,r.new_check,if(c.g_rank is null,'NOT_SCORED',if(r.observed_by_cutoff,'ARCHIVE_INPUT_PRESENT','UNRESOLVED')) evidence
           from current0 c left join result r on r.branch='07T' and r.sid=c.sid order by c.g_rank,c.sid)
           to ? (format csv,header)""",[str(tmp/'十一月全池.csv')])
        save(tmp,HERE,CODE,pins,times,stats,'核对07T及历史年报分支已选出的毛利与资产在两批文件中的实际内容和截止关系。不能证明整份选报可用、SEC核对当时完成、历史资格、全市场覆盖或实时运行。只用年报，观察结果不改旧榜。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()

