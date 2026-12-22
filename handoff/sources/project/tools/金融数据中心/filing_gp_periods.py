"""Trace direct reported gross profit across all financial keys. This is input QA, with no scoring or recomputation of any factor."""
import tempfile,os
from pathlib import Path
from center import guard,M,V,check,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from filing_end_replay import PROOF as PRIOR,POLICY as BASE
from filing_period_audit import files
from filing_period_index import Z
from merger_periods import SCREEN
SCRIPT=Path(__file__)
OUT=WORK/'毛利原报期间及币种'/sha(SCRIPT)[:16]
REPORT=OUT/'直接披露.json'
DATA=OUT/'逐键定位.parquet'
POLICY=dict(BASE,目标='核对每条毛利与原始申报、开始日期、实际期末、资产单位及同件归属关系，分出缺证与期间混淆。',
 范围='冻结财务表全部六种维度，直接来源限经独立回查索引的申报，缺直接标准标签单列，不等同于无毛利。',
 输入='财务表原值、原始申报索引、公司事实精确金额、上期财季结束日。期间仅参考原报，禁止从当前重述倒推。',
 判断规则='季度以上一财政季度末的次日作为候选开始，年度与滚动以上年同一财政期末次日作为候选开始。仅用同一代码已于本次原报前登记的上一期。重复且不同结束日、无上一期、异常跨度留待核。对照同一注册号及申报号、相同表单与日期、精确起止期及金额，分别检查单位。所有匹配均只作线索。',
 业务边界='财季末不保证主体连续。75至105日季度和350至380日整年只是筛查范围。年度报告未直接列出第4季或季度报告未列出滚动值时不能以年度或累计值替代。名册币种不替代历史原报单位。重述时点独立待证。',
 输出='逐键状态和单件对照定位，资料不足与同值但期间不同单列。仅在唯一且直接定位时列出原报单位、事实定位和单位差异。不得改动正式入口。',
 独立验收='对照原始键、SEC标签、历史分母及原件回查已知案例。验证零、缺数、同值异期、重复期、年度及季度反例和各类计数。')
def prepare(db):
    record,cfg,parts=files()
    check(sha(PRIOR)=='b5f8d40d59e47e107e019bcfa4d39cebf8932a779ddda1cc8ed78fe6a8d6aa32','日期复验')
    paths=[p for p in read(SCREEN)['partitions'] if '/fundamentals/' in p]
    expected=read(SCREEN)['partitions']
    check(len(paths)==37 and all(sha(Path(p))==expected[p] for p in paths),'分区')
    for name,fileset in [('f',paths),('a',list(read(Z)['parts'])),('loc',list(parts.values()))]:
        db.read_parquet(fileset,hive_partitioning=False).create_view(name)
    sql=db.execute
    sql("""create temp table statements as select f.ticker,f.dimension,f.date,f.reportperiod,f.fiscalperiod,
         f.gp,f.assets,a.cik,a.security_id,a.currency,a.original_form,a.possible_id as acc,a.link_state,
         4*cast(left(f.fiscalperiod,4) as int)+if(right(f.fiscalperiod,2)='FY',4,try_cast(right(f.fiscalperiod,1) as int)) as slot
         from f join a using(ticker,dimension,date,reportperiod) where a.field='assets'""")
    check(sql("""select count(*),count(distinct(ticker,dimension,date,reportperiod)),countif(slot is null)
            from statements""").fetchone()==(3245355,3245355,0),'原始键')
    sql("""create temp table ends as select ticker,dimension,slot,reportperiod,min(date) first_seen from statements
           where dimension in ('ARQ','ARY') group by 1,2,3,4""")
    sql("""create temp table eligible_ends as select s.ticker,s.dimension,s.date,s.reportperiod,count(*) versions,
           if(count(*)=1,min(e.reportperiod),null) previous_period
           from statements s join ends e on e.ticker=s.ticker and e.dimension=if(s.dimension='ARY','ARY','ARQ')
           and e.slot=s.slot-if(s.dimension='ARQ',1,4) and e.first_seen<s.date
           where s.dimension in ('ARQ','ARY','ART') group by 1,2,3,4""")
    sql("""create temp table base as select s.*,coalesce(e.versions,0) versions,e.previous_period,
           e.previous_period::date+1 begin_date, s.reportperiod::date-e.previous_period::date span_days,
           s.acc is not null and exists(select 1 from loc l where l.cik=s.cik and l.acc=s.acc) as has_index
           from statements s left join eligible_ends e using(ticker,dimension,date,reportperiod)""")
    sql("""create temp table mapped as select b.ticker,b.dimension,b.date,b.reportperiod,l.position_idx::bigint as seq,
         l.taxonomy_ns,l.unit,l.raw_value,l.start_day,l.end_day,l.filed_day,l.form_name,
         l.filed_day=b.date and l.form_name=b.original_form as same_form,
         l.end_day=b.reportperiod as end_matches,
         l.start_day::date=b.begin_date and l.end_day=b.reportperiod as period_ok,
         l.raw_value::decimal(38,8)=nullif(b.gp,'')::decimal(38,8) equal_value
         from base b join loc l using(cik,acc) where l.tag='GrossProfit'""")
    sql("""create temp table counts as select ticker,dimension,date,reportperiod,count(*) as labels,
           countif(end_matches) end_count,countif(same_form and period_ok) aligned,countif(period_ok) at_period,
           countif(same_form and period_ok and equal_value) hits,
           countif(same_form and end_matches and not period_ok and equal_value) other_span,
           min(seq) filter(same_form and period_ok) seq,min(taxonomy_ns) filter(same_form and period_ok) ns,
           min(unit) filter(same_form and period_ok) unit
           from mapped group by 1,2,3,4""")
    sql("""create temp table resolved as select b.ticker,b.dimension,b.date,b.reportperiod,b.cik,b.acc,b.security_id,b.versions,b.previous_period,
        b.span_days,b.link_state,b.currency,b.gp='' missing_gp,coalesce(labels,0) labels,coalesce(end_count,0) end_count,coalesce(at_period,0) at_period,
        coalesce(aligned,0) aligned,coalesce(hits,0) hits,coalesce(other_span,0) other_span,
        if(aligned=1,seq,null) position_idx,if(aligned=1,ns,null) taxonomy_ns,if(aligned=1,unit,null) reported_unit,
        case when left(b.dimension,2)='MR' then 'REVISION_UNPROVEN'
           when b.acc is null then 'NO_UNIQUE_FILING' when not has_index then 'OUTSIDE_FACT_INDEX'
           when b.gp='' then 'BLANK_GROSS_PROFIT'
           when labels is null then 'NO_DIRECT_TAG' when end_count=0 then 'OTHER_END'
           when versions=0 then 'NO_PRIOR_PERIOD' when versions>1 then 'MULTIPLE_PRIOR_PERIODS'
           when not if(b.dimension='ARQ',span_days between 75 and 105,span_days between 350 and 380) then 'UNUSUAL_SPAN'
           when at_period=0 then if(other_span>0,'OTHER_SPAN_SAME_VALUE','NO_DIRECT_SPAN')
           when aligned=0 then 'FILING_REVIEW' when aligned>1 then 'MULTIPLE_FACTS'
           when hits=0 then 'NUMBER_REVIEW' when unit<>currency then 'DIRECT_UNIT_REVIEW' else 'DIRECT_VALUE_MATCH' end as state
        from base b left join counts using(ticker,dimension,date,reportperiod)""")
def run():
    guard(OUT,4<<30)
    with connect() as db:
        prepare(db)
        sql=db.execute
        check(sql('select count(*),count(distinct(ticker,dimension,date,reportperiod)) from resolved').fetchone()==(3245355,3245355),'覆盖')
        stats=[list(x) for x in sql('select dimension,state,count(*) from resolved group by 1,2 order by 1,2').fetchall()]
        totals=dict(sql('select state,count(*) from resolved group by 1 order by 1').fetchall())
        check(sql("select count(*) from resolved where starts_with(dimension,'MR') and (state<>'REVISION_UNPROVEN' or acc is not null)").fetchone()==(0,),'重述混入')
        print(totals,flush=True)
        OUT.parent.mkdir(exist_ok=True,parents=True)
        if not OUT.exists():
            with tempfile.TemporaryDirectory(dir=OUT.parent,prefix='毛利期间-') as stage:
                p=Path(stage)/'result'
                p.mkdir()
                f=p/DATA.name
                check("'" not in str(f),'路径')
                sql(f"copy (select * from resolved order by ticker,dimension,date,reportperiod) to '{f}' (format parquet,compression zstd)").fetchall()
                data=dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,source=sha(PRIOR),raw=sha(SCREEN),amounts=sha(Z),
                      data=sha(f),row_count=3245355,stats=stats,totals=totals,eligible=False,corrected=0)
                save_new(p/REPORT.name,data)
                guard(OUT,3<<30)
                os.rename(p,OUT)
        check(sha(DATA)==read(REPORT)['data'] and read(REPORT)['stats']==stats and
          sql("""select count(*) from ((select * from resolved except all select * from read_parquet(?)) union all
              (select * from read_parquet(?) except all select * from resolved))""",[str(DATA),str(DATA)]).fetchone()==(0,),'完整回读')
        print(sha(REPORT))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
