"""Scan the complete Sharadar balance-sheet key space against SEC amounts without accepting or replacing any values."""
import argparse
import csv
import tempfile
from collections import Counter
from pathlib import Path

from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new,acquisition
from governance import PLAN,RULE,WORK,QUEUE,FIELDS
from normalize import connect
from quote_check import checked_manifest
from fiscal_numeric import OUT as NUM,POLICY as P,verify_part,context
from fiscal_link import OUT as LK
from fiscal_replay import OUT as REP
from vintages import Q

SCRIPT=Path(__file__)
OUT=WORK/'资产负债逐键比对'/sha(SCRIPT)[:16]
NAMES=['assets','liabilities','equity']
POLICY=dict(P,目标='核对所有财报键的资产、负债与归属母公司权益三列，定位源值和计量冲突，独立追踪影响。',
 范围='全部财务分区、全部六种维度，各检查三列。年度、季度、滚动期的时点余额单独定位，原报与重述不混用。',
 业务边界='资产负债为时点余额。SEC 期末可能归至月末，主体、期间、归属母公司、币种和版本须另证。结论只供追查，不作为数值更正。',
 输入='D005、D002、对照申报、季度包完整定位、原试算引用及既有 132 项更正线索。原件序号由原始 ZIP、所属季度和表内记录号还原。',
 输出='每键每字段保留原字符串、候选值与单位、定位、申报和修订、异常、口径差异及不准用标记。',
 判断规则='仅在单一日期匹配、CIK 与申报名册相符、登记日和实际期末均相符时比较。标准分类法整表时点余额，禁止把分部、共同申报、流动负债或含少数股东权益的合计替代母公司权益。MR 不借用 AR。名册币种仅作同币种候选，报告期币种另证。',
 核验依据='季度来源原件、既有定位和 10-K、10-Q、过渡期、历史及境外定期表单。标准 us-gaap Assets、Liabilities、StockholdersEquity 及 ifrs Assets、Liabilities、EquityAttributableToOwnersOfParent。',
 容差='不转换币种、缩放或配平。十进制原值直接核对。空值、真零、超精度、不同上下文单列。',
 异常分类='无申报号、未覆盖、键不合、期末归一、重述待证、列缺值、标签不明、单位冲突、披露多值、金额不同。相同值也未通过独立验收。',
 修复方法='来源冲突逐件追查原报展示与隐藏标签、币种和修订。只在依赖与复核全部通过时另立更正层。',
 修复边界='未经独立确认不得修正；D、P、E 均禁止正式使用。不覆盖原记录或既有更正线索。',
 关联影响='Q10、Q11、Q21、Q22 与历史财务输入。分区级结论不替代具体字段、版本及用途。',
 独立验收='对照完整季度原始字节、独立解析结果、原数值和币种，检查不同实现逐字段差集与已知反例。',
 失败恢复='先重核所有原件、程序和分区，已完成年度原子复用。状态不随写盘完成自动通过。',
 完成条件='原键三字段逐个可查、数量无损、缺口有据、更正线索完整保留。仅记录阶段检查。')

def scope():
    proof=acquisition()['tables']
    files=checked_manifest('fundamentals',proof)
    tickers=checked_manifest('tickers',proof)
    record=read(NUM/'金额原件.json')
    cfg=context()
    check(len(POLICY)==16 and read(NUM/'范围.json')==cfg and record['binding']==sha(NUM/'范围.json') and
          set(record['parts'])==set(cfg['sources']),'numeric source')
    for k,h in record['parts'].items():
        folder=NUM/k[:-4]
        check(sha(folder/'回读.json')==h,'quarter receipt')
        verify_part(folder,k,cfg['sources'][k],record['binding'])
    a=read(LK/'回查/回读.json')
    ledger=read(LK/'依据.json')
    location=LK/'回查/快照逐键.parquet'
    check(ledger['files']==files and ledger['source']==proof['fundamentals'] and
       a['binding']==sha(LK/'依据.json') and sha(location)==a['files'][location.name] and
       read(REP/'范围.json')['ledger']==sha(LK/'回查/回读.json') and
       read(REP/'财报时点回查.json')['scope']==sha(REP/'范围.json'),'time coverage')
    for p in (QUEUE,FIELDS):
        check(sha(p)==read(PLAN)['artifacts'][p.name],'scope')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[i for i in csv.DictReader(f) if i['dataset']=='fundamentals' and i['parent'] in ('Q10','Q11','Q21')]
    for parent in ('Q10','Q11','Q21'):
        check({j['input']:j['expected_sha256'] for j in jobs if j['parent']==parent}==files,'task list')
    defs={r['field']:r['source'] for r in read(FIELDS) if r['table']=='fundamentals' and r['field'] in NAMES+['fxusd']}
    check(len(defs)==4,'dictionary')
    return dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,definitions=defs,
      files=files,tickers=tickers,rows=proof['fundamentals']['rows'],jobs={j['id']:j['input'] for j in jobs},
      numeric=sha(NUM/'金额原件.json'),reference=sha(location),prior=sha(REP/'财报时点回查.json'),
      locator=sha(LK/'依据.json'),known=sha(Q/'Q13_vintages.json'))

def init(d,cfg):
    records=read(NUM/'金额原件.json')
    roots=[NUM/k[:-4] for k in records['parts']]
    d.execute("set memory_limit='4GB'")
    d.execute("""create temp table filers as select adsh,lpad(cik,10,'0') as issuer,form,filed,period,sub_line,
       regexp_extract(filename,'/([0-9]{4}q[1-4])/filers.parquet$',1) as pack from read_parquet(?,filename=true)""",
       [[str(p/'filers.parquet') for p in roots]])
    check(d.execute("select count(*),count(distinct adsh),countif(pack<>'') from filers").fetchall()[0]==
         (records['counts']['filings'],)*3,'submission keys')
    d.execute("""create temp table facts as with candidates as
       (select adsh,ddate,uom,value,version,num_line,tag,regexp_extract(filename,'/([0-9]{4}q[1-4])/hits.parquet$',1) as pack,case when tag='Assets' then 'assets'
       when tag='Liabilities' then 'liabilities' else 'equity' end as field
       from read_parquet(?,filename=true) where segments='' and coreg='' and qtrs='0' and
       ((starts_with(version,'us-gaap/') and tag in ('Assets','Liabilities','StockholdersEquity')) or
        (starts_with(version,'ifrs/') and tag in ('Assets','Liabilities','EquityAttributableToOwnersOfParent'))))
       select f.adsh,f.field,count(*) as options,min(uom) unit,min(value) amount,
       min(num_line) num_line,min(tag) tag,min(version) taxonomy from candidates f join filers s on s.adsh=f.adsh and
       s.period=f.ddate and s.pack=f.pack group by 1,2""",[[str(p/'hits.parquet') for p in roots]])
    d.execute("""create temp table currencies as select ticker,permaticker,currency from read_parquet(?,hive_partitioning=false)
              where "table"='fundamentals'""",[list(cfg['tickers'])])
    check(d.execute('select count(*)=count(distinct ticker) from currencies').fetchall()[0][0],'currency overlap')
    d.read_parquet(str(LK/'回查/快照逐键.parquet')).create_view('coverage')
    d.execute("""create temp table ids as select distinct cik,accessionNumber,form from read_parquet(?)""",
         [list(read(LK/'依据.json')['sec'])])
    check(d.execute('select count(*)=count(distinct(cik,accessionNumber)) from ids').fetchall()[0][0],'form uniqueness')

def year_data(d,path,y):
    d.execute("""create or replace temp table amounts as
        with selected as (select r.*,h.assets,h.equity,h.liabilities,h.fxusd,t.currency from
            read_parquet(?,hive_partitioning=false) h join coverage r using(ticker,dimension,date,reportperiod)
            join currencies t on t.ticker=r.ticker and r.security_id='SHARADAR:'||t.permaticker),
        expanded as (select * from selected unpivot include nulls (original for field in (assets,liabilities,equity))),
        joined as (select x.ticker,x.security_id,x.cik,x.cik_size,x.link_state,x.dimension,x.date,x.reportperiod,x.field,
          x.original,x.currency,x.fxusd,x.matching,x.disputed_day,x.amendments,x.possible_id,s.pack,s.sub_line,
          s.issuer,s.filed,s.period,s.form,i.form original_form,f.options,
          if(f.options=1,f.num_line,null) num_line,if(f.options=1,f.unit,null) unit,if(f.options=1,f.amount,null) amount,
          if(f.options=1,f.tag,null) tag,if(f.options=1,f.taxonomy,null) taxonomy
          from expanded x left join filers s on x.possible_id=s.adsh
          left join ids i on i.cik=x.cik and x.possible_id=i.accessionNumber
          left join facts f on f.adsh=x.possible_id and f.field=x.field),
        checked as (select *,case
          when matching<>'ONE_DATE_CANDIDATE' then matching
          when pack is null then 'NO_FSDS'
          when issuer is distinct from cik or form is distinct from original_form then 'ISSUER_OR_FORM'
          when filed is distinct from replace(date,'-','') then 'FILING_DAY'
          when period is distinct from replace(reportperiod,'-','') then 'PERIOD_REVIEW'
          when options is null then 'NO_STANDARD_FACT'
          when options>1 then 'MULTIPLE_CONTEXT'
          when original is null or original='' then 'VENDOR_BLANK'
          when amount is null or amount='' then 'SEC_BLANK'
          when currency='' or unit='' then 'UNKNOWN_UNIT'
          when currency<>unit then 'DIFFERENT_UNIT'
          when not regexp_full_match(amount,'-?[0-9]{1,30}([.][0-9]{1,8})?') or
               not regexp_full_match(original,'-?[0-9]{1,30}([.][0-9]{1,8})?') then 'PRECISION_REVIEW'
          when try_cast(amount as decimal(38,8))=try_cast(original as decimal(38,8)) then 'SAME_NUMBER'
          else 'DIFFERENT_NUMBER' end as result from joined)
        select *,case when result in ('DIFFERENT_NUMBER','DIFFERENT_UNIT','ISSUER_OR_FORM','FILING_DAY') or link_state='E'
           then 'E' when result='SAME_NUMBER' then 'D' else 'P' end diagnostic,false eligible from checked""",[path])
    count,distinct,all_year=d.execute("""select count(*),count(distinct(ticker,dimension,date,reportperiod,field)),
        countif(left(date,4)=?) from amounts""",[y]).fetchall()[0]
    check(count==distinct==all_year==3*d.execute('select count(*) from read_parquet(?)',[path]).fetchall()[0][0],'all fields '+y)
    rows=[list(x) for x in d.execute('select dimension,field,result,count(*) from amounts group by 1,2,3 order by 1,2,3').fetchall()]
    check(sum(x[-1] for x in rows)==count,'status totals')
    return rows

def run(trial):
    guard(OUT,7<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=scope()
    key=save_new(OUT/'范围.json',cfg)
    files={Path(p).parent.name[5:]:p for p in cfg['files']}
    check(len(files)==len(cfg['files']),'partitions')
    totals=Counter()
    refs={}
    with connect() as d:
        ready=False
        for y,p in sorted(files.items()):
            if trial and y not in ('1990','2024'):
                continue
            folder=OUT/y
            if not folder.exists():
                if not ready:
                    init(d,cfg)
                    ready=True
                guard(OUT,5<<30)
                rows=year_data(d,p,y)
                with tempfile.TemporaryDirectory(dir=OUT) as root:
                    dest=Path(root)/y
                    dest.mkdir()
                    result=dest/'金额.parquet'
                    d.execute('copy amounts to ? (format parquet,compression zstd)',[str(result)])
                    d.read_parquet(str(result)).create_view('saved',replace=True)
                    for a,b in [('saved','amounts'),('amounts','saved')]:
                        check(not d.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'write verification')
                    check(sha(SCRIPT)==cfg['program'],'program drift')
                    save_new(dest/'回读.json',dict(binding=key,source=cfg['files'][p],values=sha(result),summary=rows,eligible=False))
                    dest.rename(folder)
            ref=folder/'回读.json'
            data=read(ref)
            check(data['binding']==key and data['source']==cfg['files'][p] and data['values']==sha(folder/'金额.parquet'),'part')
            refs[y]=sha(ref)
            for dim,f,state,n in data['summary']:
                totals[state]+=n
            if trial or len(refs)%10==0:
                print(y,sum(totals.values()),dict(totals),flush=True)
    if not trial:
        check(sum(totals.values())==cfg['rows']*3 and len(refs)==len(files),'full population')
        print(save_new(OUT/'逐键汇总.json',dict(binding=key,parts=refs,counts=dict(totals),eligible=False)),dict(totals))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--trial',action='store_true')
    with external_output_lock(M/'资产负债逐键.lock'):
        run(parser.parse_args().trial)
