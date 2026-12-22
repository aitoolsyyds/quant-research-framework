"""Compare dates before and after nearest-month-end reporting, using exactly located raw facts and precise units."""
import os,tempfile
from pathlib import Path
from center import guard,read,check,sha,M,V,external_output_lock
from governance import PLAN,RULE,WORK
from normalize import connect
from evidence import save_new
from filing_period_audit import files,PROOF
from filing_period_index import Z
from filing_dual_review import REPORT as RAW,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'季度包期末与原始披露对账'/sha(SCRIPT)[:16]
REPORT=OUT/'全分区.json'
DATA=OUT/'逐项.parquet'
POLICY=dict(BASE,目标='按SEC季度包两个日期定义复验全部已定位余额原件，区分归整、期间冲突、相等距离及缺证。',
 范围='37个分区的全部唯一季包行，按原始文件和行号计一次，并回算全部归属字段。对无唯一来源的字段不作日期推断。',
 输入='资产、负债、权益金额证据，SEC提交登记和季度表期末、经全量复查的Companyfacts原始事实，35份原件对照。',
 核验依据='https://www.sec.gov/files/financial-statement-data-sets.pdf 表SUB的period和NUM的ddate按最近月末归整。实际期间按每个原事实而非财报发布日期确定。',
 判断规则='只在原始注册号、登记日、原表单、标签、币种和十进制值相符且同一日仅一个对应金额时归类。原始期末存在多个候选、相邻月末等距、相同金额但不同期末单列。保留不同单位或金额的原状态。',
 业务边界='Companyfacts和季包均来自SEC。原始日期吻合只解释归整，不确认证券连续、历史币种、指标用途或供应商到达时间。不能用未核的金额填空。',
 输出='按季包及NUM行号单独存储不重复的定位、日期口径和对照数量。通过冻结金额表回查证券、单位、金额、期间和三列明细。',
 独立验收='另一实现读取日期和原始数组，逐行核对最近月末、来源重合、歧义、缺失和反例。')
def init(db,parts,paths):
    db.read_parquet(parts,hive_partitioning=False).create_view('facts')
    db.read_parquet(paths,hive_partitioning=False).create_view('amt')
    sql=db.execute
    sql("""create temp table target as select pack,num_line,cik,issuer,possible_id as acc,tag,field,
        case when taxonomy like 'us-gaap/%' then 'us-gaap' when taxonomy like 'ifrs/%' then 'ifrs-full' end as taxonomy_ns,
        amount,unit,reportperiod,date,period,filed,original_form,form, count(*) n
        from amt where num_line is not null group by all""")
    sql("""create temp table combinations as select a.pack,a.num_line,f.position_idx::bigint as ordinal,f.end_day,
         f.filed_day,f.form_name, f.unit=f_unit as unit_ok, f.raw_value::decimal(38,8)=nullif(a.amount,'')::decimal(38,8) as same_number,
         f.end_day=a.reportperiod as same_period,f.filed_day=a.date and f.form_name=a.original_form as same_form,
         f.unit as fact_unit
         from (select *,unit f_unit from target) a join facts f using (cik,acc,tag,taxonomy_ns)
         where f.start_day is null""")

def evaluate(db):
    db.execute("""create temp table comparison as with v as
       (select pack,num_line,count(*) choices,countif(same_period) dated,
       countif(same_period and unit_ok) denominated,
       countif(same_period and unit_ok and same_number) matched,
       countif(same_period and unit_ok and same_number and same_form) exact,
       countif(unit_ok and same_number and same_form and not same_period) alternate,
       min(ordinal) filter(same_period and unit_ok and same_number and same_form) as pos
       from combinations group by 1,2),
       dates as (select *,strptime(period,'%Y%m%d')::date q,reportperiod::date actual from target),
       distances as (select *,abs(q-actual) gap,day(actual) l,last_day(actual)-actual r from dates)
       select pack,num_line,n,field,acc,cik,reportperiod,period,gap,issuer=cik as same_issuer,
       replace(date,'-','')=filed as same_day,form=original_form as form_equal,
       coalesce(choices,0) choices, coalesce(dated,0) dated,coalesce(denominated,0) denominated,
       coalesce(matched,0) matched,coalesce(exact,0) exact,coalesce(alternate,0) alternate,
       case when exact=1 then pos end as ordinal,
       case when q<>last_day(q) or gap<>least(l,r) then 'OUTSIDE_NEAREST'
           when gap=0 then 'ALREADY_END' when l=r then 'TIE' else 'NEAREST_END' end as geometry,
       case when issuer<>cik or replace(date,'-','')<>filed or form<>original_form then 'SUBMISSION_REVIEW'
            when amount='' then 'EMPTY_SEC_AMOUNT'
            when choices is null then 'NO_ACC_TAG'
            when dated=0 and alternate>0 then 'OTHER_END_SAME_NUMBER'
            when dated=0 then 'NO_PERIOD'
            when denominated=0 then 'UNIT_UNCONFIRMED'
            when matched=0 then 'NUMBER_UNCONFIRMED'
            when exact=0 then 'FORM_OR_FILING_DATE'
            when exact<>1 or denominated<>1 then 'MULTIPLE_CONTEXT'
            when q<>last_day(q) or gap<>least(l,r) then 'OUTSIDE_NEAREST'
            when gap=0 then 'SAME_END'
            when l=r then 'TIE' else 'SUPPORTED_ROUNDING' end as assessment
       from distances left join v using(pack,num_line)""")
def run():
    guard(OUT,3<<30)
    record,cfg,parts=files()
    check(sha(PROOF)=='26bbdfde60401408994f9f377fc7f5906e3f47eb1f2c61f63d2f2a41dffc349e' and
          all(sha(Path(f))==h for f,h in read(PROOF)['parts'].items()) and
          sha(RAW)=='27d59e6b506c5a42e2f74b14659be21e987be282a6a698fa71a1a8e886e8ab6c','独立定位')
    with connect() as db:
        init(db,list(parts.values()),list(read(Z)['parts']))
        sql=db.execute
        check(sql("select count(*),sum(n),count(distinct(pack,num_line)),countif(taxonomy_ns is null) from target").fetchone()==(769224,1737341,769224,0),'唯一位置')
        check(sql("""select count(*) from facts where tag in ('Assets','Liabilities','StockholdersEquity','EquityAttributableToOwnersOfParent')
          and (start_day is not null or not regexp_full_match(raw_value,'-?[0-9]{1,30}([.][0-9]{1,8})?'))""").fetchone()==(0,),'金额精度')
        evaluate(db)
        stats={s:[a,b] for s,a,b in sql('select assessment,count(*),sum(n) from comparison group by 1 order by 1').fetchall()}
        shifted={s:[a,b] for s,a,b in sql('select assessment,count(*),sum(n) from comparison where gap>0 group by 1 order by 1').fetchall()}
        check(sum(x[1] for x in shifted.values())==144960 and sum(x[0] for x in stats.values())==769224,'对账')
        probe=sql("""select ticker,assessment,count(*) from amt join comparison c using(pack,num_line)
              where amt.unit<>amt.currency and c.gap>0 group by 1,2 order by 1,2""").fetchall()
        check(sum(x[2] for x in probe)==163,'原件范围')
        print(stats,shifted,probe,flush=True)
        OUT.parent.mkdir(exist_ok=True,parents=True)
        if not OUT.exists():
            with tempfile.TemporaryDirectory(dir=OUT.parent,prefix='期末核查-') as stage:
                tmp=Path(stage)/'commit'
                tmp.mkdir()
                f=tmp/DATA.name
                check("'" not in str(f),'路径')
                sql(f"copy (select * from comparison order by 1,2) to '{f}' (format parquet,compression zstd)").fetchall()
                doc=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),proof=sha(PROOF),
                   direct=sha(RAW),data=sha(f),source=sha(Z),stats=stats,shifted=shifted,probe=[list(x) for x in probe],eligible=False,corrected=0)
                save_new(tmp/REPORT.name,doc)
                guard(OUT,3<<30)
                os.rename(tmp,OUT)
        check(sha(DATA)==read(REPORT)['data'] and read(REPORT)['stats']==stats and
             sql("""select count(*) from ((select * from comparison except all select * from read_parquet(?)) union all
                (select * from read_parquet(?) except all select * from comparison))""",[str(DATA),str(DATA)]).fetchone()==(0,),'差集')
        print(sha(REPORT))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
