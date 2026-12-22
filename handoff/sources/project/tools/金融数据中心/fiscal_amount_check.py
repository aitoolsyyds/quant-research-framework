"""Verify amount diagnostics via independent join logic and arbitrary-precision text comparisons."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import re

from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from fiscal_link import OUT as LK
from fiscal_numeric import OUT as N
from fiscal_numeric_audit import OUT as NA
from fiscal_amounts import OUT as A,scope,POLICY as P

SCRIPT=Path(__file__)
OUT=WORK/'资产负债独立复算'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='逐个重建余额字段与 SEC 申报候选和精确金额比较，复核原始范围与异常分母。',
 判断规则='从季度原件独立回读的原始标签按申报、位置和标准概念重建，不从比较结果筛选。按先划分缺证再核对金额的顺序，以 Decimal 核算每个可比字段。',
 独立验收='按年度重建全部源键，双向核对报表属性。按候选原件重新定位单位和对应标签，测试真零、缺值、负数、同数异币、千倍差与高精度。',
 完成条件='原表范围双向一致，三列逐字段已重演，差异零。只证明两套程序检查结论相同。')
VALID=re.compile(r'-?\d{1,30}(\.\d{1,8})?',re.ASCII)
def classify(old,raw,ccy,unit):
    if not old:
        return 'VENDOR_BLANK'
    if not raw:
        return 'SEC_BLANK'
    if not ccy or not unit:
        return 'UNKNOWN_UNIT'
    if ccy!=unit:
        return 'DIFFERENT_UNIT'
    if not VALID.fullmatch(raw) or not VALID.fullmatch(old):
        return 'PRECISION_REVIEW'
    return 'SAME_NUMBER' if Decimal(old)==Decimal(raw) else 'DIFFERENT_NUMBER'

def controls():
    for left,right,unit,state in [('0','0.0000','USD','SAME_NUMBER'),('0','','USD','SEC_BLANK'),('','0','USD','VENDOR_BLANK'),
       ('-13','-13.0000','USD','SAME_NUMBER'),('1','1','CAD','DIFFERENT_UNIT'),('13000','13','USD','DIFFERENT_NUMBER'),
       ('3','3.000000001','USD','PRECISION_REVIEW'),('9007199254740993','9007199254740992.0','USD','DIFFERENT_NUMBER')]:
        check(classify(left,right,'USD',unit)==state,'decimal control')

def verified():
    cfg=scope()
    manifest=read(N/'金额原件.json')
    audit=read(NA/'独立复核.json')
    check(audit['source']==sha(N/'金额原件.json') and set(manifest['parts'])==set(audit['parts'])
         and audit['counts']==manifest['counts'] and audit['rule']==sha(NA/'范围.json') and
         read(NA/'范围.json')['program']==sha(SCRIPT.with_name('fiscal_numeric_audit.py')),'source audit')
    for k,h in manifest['parts'].items():
        path=NA/(k[:-4]+'.json')
        check(sha(path)==audit['parts'][k] and read(path)['part']==h and read(path)['diff']==0,'package check')
    summary=read(A/'逐键汇总.json')
    check(summary['binding']==sha(A/'范围.json') and read(A/'范围.json')==cfg and
          set(summary['parts'])=={Path(p).parent.name[5:] for p in cfg['files']},'source inventory')
    for y,h in summary['parts'].items():
        path=A/y/'回读.json'
        check(sha(path)==h and read(path)['values']==sha(path.parent/'金额.parquet') and
             read(path)['binding']==summary['binding'],'year')
    return cfg,summary

def init(d,cfg):
    folders=[N/k[:-4] for k in read(N/'金额原件.json')['parts']]
    d.execute("""create temp table src as select 
       regexp_extract(filename,'/(20[0-9][0-9]q[1234])/filers[.]parquet',1) as folder,
       adsh,cik,period,form,filed,sub_line from read_parquet(?,filename=true)""",[[str(p/'filers.parquet') for p in folders]])
    d.execute("""create temp table tags as with available as (select
       regexp_extract(filename,'/(20[0-9][0-9]q[1234])/hits[.]parquet',1) folder,adsh,ddate,version,tag,num_line,uom,value,
       case when tag='Assets' then 'assets' when tag='Liabilities' then 'liabilities' else 'equity' end as field
       from read_parquet(?,filename=true) where length(coreg)=0 and length(segments)=0 and qtrs='0' and
         (version like 'us-gaap/%' and tag in ('Assets','Liabilities','StockholdersEquity')
          or version like 'ifrs/%' and tag in ('Assets','Liabilities','EquityAttributableToOwnersOfParent')))
       select e.*,count(*) over w n from available e join src s using(adsh,folder) where s.period=e.ddate
       window w as (partition by e.adsh,field) qualify row_number() over w=1""",[[str(p/'hits.parquet') for p in folders]])
    check(d.execute("select count(*) from src where folder=''").fetchall()==[(0,)],'source location')
    d.read_parquet(str(LK/'回查/快照逐键.parquet')).create_view('mapping')
    d.execute("""create temp table statements as select distinct cik,accessionNumber,form from read_parquet(?)""",
           [list(read(LK/'依据.json')['sec'])])
    d.execute("""create temp table fx as select ticker,currency,permaticker from read_parquet(?,hive_partitioning=false)
                 where "table"='fundamentals'""",[list(cfg['tickers'])])

def test_year(d,y,p):
    d.read_parquet(str(A/y/'金额.parquet')).create_view('r',replace=True)
    d.read_parquet(p,hive_partitioning=False).create_view('raw',replace=True)
    d.execute("""create or replace temp table expanded as select a.ticker,a.dimension,a.date,a.reportperiod,
         a.fxusd,fx.currency,m.cik,m.cik_size,m.security_id,m.link_state,m.matching,m.possible_id,
         m.amendments,m.disputed_day,b.field,b.original from raw a join fx using(ticker)
         join mapping m using(ticker,dimension,date,reportperiod)
         cross join lateral (values('assets',a.assets),('liabilities',a.liabilities),('equity',a.equity)) b(field,original)
         where m.security_id='SHARADAR:'||fx.permaticker""")
    keys=','.join(d.sql('select * from expanded').columns)
    for left,right in [('r','expanded'),('expanded','r')]:
        check(not d.execute(f'select {keys} from {left} except all select {keys} from {right} limit 1').fetchall(),'all inputs '+y)
    check(d.execute('select count(*) from r').fetchall()[0][0]==3*d.execute('select count(*) from raw').fetchall()[0][0],'source count')
    d.execute("""create or replace temp table annotated as
      select r.*,case when r.possible_id is null then r.matching
          when s.adsh is null then 'NO_FSDS'
          when cast(s.cik as bigint)<>cast(r.cik as bigint) or st.form is distinct from s.form then 'ISSUER_OR_FORM'
          when replace(r.date,'-','')<>s.filed then 'FILING_DAY'
          when replace(r.reportperiod,'-','')<>s.period then 'PERIOD_REVIEW'
          when t.adsh is null then 'NO_STANDARD_FACT' when t.n<>1 then 'MULTIPLE_CONTEXT'
          else 'COMPARE' end as rule,
        (r.pack is not distinct from s.folder and r.sub_line is not distinct from s.sub_line and
         r.issuer is not distinct from lpad(s.cik,10,'0') and r.filed is not distinct from s.filed and r.period is not distinct from s.period
         and r.original_form is not distinct from st.form and r.form is not distinct from s.form and
         r.options is not distinct from t.n and r.num_line is not distinct from (case when t.n=1 then t.num_line end)
         and r.amount is not distinct from (case when t.n=1 then t.value end) and r.tag is not distinct from (case when t.n=1 then t.tag end)
         and r.taxonomy is not distinct from (case when t.n=1 then t.version end) and r.unit is not distinct from (case when t.n=1 then t.uom end)) locators
       from r left join src s on s.adsh=r.possible_id left join tags t on t.adsh=s.adsh and t.field=r.field
        left join statements st on st.cik=r.cik and st.accessionNumber=r.possible_id""")
    check(not d.execute("""select 1 from annotated where not locators or eligible or (rule<>'COMPARE' and result<>rule)
        or diagnostic<>case when link_state='E' or result in ('FILING_DAY','ISSUER_OR_FORM','DIFFERENT_NUMBER','DIFFERENT_UNIT')
                 then 'E' when result='SAME_NUMBER' then 'D' else 'P' end limit 1""").fetchall(),'locators or scope '+y)
    counts=Counter()
    q=d.execute("""select original,amount,currency,unit,result from annotated where rule='COMPARE'""")
    while batch:=q.fetchmany(8192):
        for a,b,c,u,r in batch:
            check(classify(a,b,c,u)==r,'decimal mismatch')
            counts[r]+=1
    counts.update(dict(d.execute("select rule,count(*) from annotated where rule<>'COMPARE' group by 1").fetchall()))
    check(sum(counts.values())==d.execute('select count(*) from r').fetchall()[0][0],'year coverage')
    return dict(counts)

def run():
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    controls()
    cfg,summary=verified()
    key=save_new(OUT/'范围.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),
       policy=POLICY,scope=sha(A/'逐键汇总.json'),audit=sha(NA/'独立复核.json')))
    years={Path(p).parent.name[5:]:p for p in cfg['files']}
    parts={}
    totals=Counter()
    with connect() as d:
        ready=False
        for y in sorted(years,key=lambda k:(k not in ('1990','2024'),k)):
            ref=OUT/(y+'.json')
            if not ref.exists():
                if not ready:
                    init(d,cfg)
                    ready=True
                counts=test_year(d,y,years[y])
                check(read(OUT/'范围.json')['program']==sha(SCRIPT),'program binding')
                save_new(ref,dict(binding=key,year=y,source=summary['parts'][y],counts=counts,difference=0,eligible=False))
            doc=read(ref)
            check(doc['binding']==key and doc['source']==summary['parts'][y] and doc['year']==y and doc['difference']==0,'year reference')
            totals.update(doc['counts'])
            parts[y]=sha(ref)
            if len(parts)<=2 or len(parts)%10==0:
                print(y,len(parts),sum(totals.values()),flush=True)
    check(totals==Counter(summary['counts']) and sum(totals.values())==cfg['rows']*3,'independent totals')
    print(save_new(OUT/'逐年复核.json',dict(binding=key,counts=dict(totals),parts=parts,eligible=False)),dict(totals))
if __name__=='__main__':
    with external_output_lock(M/'财报逐字段复核.lock'):
        run()
