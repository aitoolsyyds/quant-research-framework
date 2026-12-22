from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]

from issuer_disputed_book import REPORT as BOOK,COVER,AX,ROOT,source_file
from issuer_disputed_balance import fmt
from issuer_facts_scan import REPORT as MATCH
from datetime import date
DEST=OUT/'实际期间与列报日分离'
REPORT=DEST/'期间核验与剩余范围.json'
POLICY=dict(BASE,目标='由按周结账的已确认案例，反查剩下全部原始资产在输入日相符但申报封面采用其他期末的关联。避免将明确列报习惯误作错误。',
 范围='全部19个余额只在输入日相符且封面采用索引日的关联。另按329个差异关联、970个实际旧观察给出复验状态。保留无引用的问题及历史采用的备选路径。',
 输入='原报正文、会计政策、资产负债表表头及两列原额、原始事实位置、原报受理时间与前版信息。',
 判断规则='只接受原报明示同一期间按日历季末列报、封面和政策实际期间相同、当前列日期与金额单位逐一相符。其他日期不做规则外推。多份同日申报、代用资料缺证均隔离。',
 输出='原始说明位置、当期资产标签、比例、原始数和余额对比。逐申报、逐引用、逐证券月的日期状态和下一步直接核查分组。',
 业务边界='解除单一日期疑点不授予用途资格，不推断实际可用时间和金额字段的正式版本。保留单独的实际财务期末。未触发的旧月不受本清单认证。',
 独立验收='原报可读表与SEC结构化数组按原行精确对照。用旧历史引用按日期和原行双向差集，独立核对适用与限制边界。')
def init(db):
    db.execute("set timezone='UTC'")
    pins={}
    for r,h,vs in [(BOOK,'7b575ce01d965f0009a0f83a7706e7220805e6beb695988d6917a40e5e3719a6',{'d0':'逐申报','a0':'历史引用','panel':'按月处置'}),
         (COVER,'3390a87b04efaa2d111f2c1b776ccb2e98649659971f15cb6dcb1eef251274cd',{'prev0':'原行与前版'}),
         (MATCH,'b1318b8127d3434149fde747ba7facb1f59ac49221c82416e2c551c8802b6065',{'f0':'风险原值'})]:
        check(sha(r)==h,'版本');pins[str(r)]=h
        for k,f in vs.items():
            p=r.parent/(f+'.parquet')
            check(sha(p)==read(r)['files'][p.name],'文件');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    items=[]
    for idx,co,acc,src,shown,inp in db.execute("""select idx,company,acc,src,stated,reportperiod from d0
       where bucket='ASSET_INPUT' and outcome='INDEX_END' order by 1""").fetchall():
        p,rc=source_file(src)
        for loc in (p,rc):
            pins[str(loc)]=sha(loc);check(pins[str(loc)]==read(BOOK)['source'][str(loc)],'原件')
        check(co=='0000817720' and date.fromisoformat(shown).weekday()==5,'按周结账')
        text=clean(p.read_text(errors='replace')).replace(' ,',',')
        rule=text.index('financial statements have been shown as ending on calendar quarter end dates')
        check(fmt(shown) in text[rule-900:rule] and 'unless otherwise indicated' in text[rule:rule+260],'财报政策')
        section,=[i.start() for i in re.finditer(r'consolidated balance sheets',text,re.I)
               if re.search(r'in (?:millions|thousands)',text[i.end():i.end()+152],re.I)]
        blob=text[section:text.index('LIABILITIES',section)].strip()
        header=blob[:blob.index('ASSETS')]
        unit,=re.findall('in (thousands|millions)',header)
        scale={'thousands':1000,'millions':1000000}[unit]
        label=header.split('(unaudited)')[-1].strip()
        m=re.fullmatch(r'([A-Za-z]+ \d{1,2},) (?:(\d{4}) June 30,|June 30, (\d{4})) (\d{4})',label)
        check(m and m[1]+' '+(m[2] or m[3])==fmt(inp),'当前日期')
        total=re.search(r'\$ ([\d,.]+) \$ ([\d,.]+)$',blob)
        check(total and 'Other' in blob or total and 'other' in blob,'余额行')
        amt=Decimal(total[1].replace(',',''))*scale
        items.append((idx,co,acc,src,shown,inp,rule,section,label,total[1],total[2],scale,int(amt),False))
    db.execute("""create temp table proof(idx bigint,company varchar,acc varchar,src varchar,actual_end varchar,display_day varchar,
        at_note int,at_table int,labels varchar,amount0 varchar,prior0 varchar,mult int,amount bigint,eligible boolean)""")
    db.executemany('insert into proof values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',items)
    return pins
def assess(db):
    q=db.execute
    def stats(sql):return [list(x) for x in q(sql).fetchall()]
    check(stats("""select count(*),count(distinct idx),count(distinct acc),countif(p.eligible) from proof p join f0 f using(idx,company,acc)
        where f.unit='USD' and f.tag='Assets' and f.header_ok and f.span_ok and f.at_input and f.number_ok
          and f.end_day=p.display_day and p.amount=f.amount""")==[[19,19,19,0]],'原报与结构化资料')
    q("""create temp table decision as select d.* exclude(period_support,display_day),coalesce(p.display_day,d.display_day) display_day,
          d.period_support or p.idx is not null as supported,
          case when d.cnt>1 then 'MULTIPLE_FILINGS'
           when p.idx is not null then 'CALENDAR_PRESENTATION'
           when d.period_support then 'DOCUMENTED'
           when d.outcome='DISPLAY_CONFLICT' then 'DISPLAY_DISAGREES'
           when v.prior_idx is not null then 'VERSION_COLLISION'
           when d.bucket='ASSET_INDEX' and d.actual[:7]=d.reportperiod[:7] then 'WITHIN_MONTH_UNPROVEN'
           else 'LINK_OR_PERIOD' end disposition,
           v.prior_idx,v.prior_filed
       from d0 d left join proof p using(idx,acc) left join prev0 v using(idx,acc)""")
    q("""create temp table positions as select a.idx,a.acc,a.security_id,a.ticker,a.d,a.last_period,a.cutoff,
         a.accepted,a.action0,b.disposition,b.stated,b.display_day,b.reportperiod,b.filed,b.later,b.cnt,
         b.supported and b.cnt=1 and a.accepted as date_only,false eligible
         from a0 a join decision b using(idx,acc,security_id)""")
    q("""create temp table latest as select security_id,d,count(*) n,countif(date_only) explained,
          countif(not date_only) pending,countif(not date_only and last_period) latest_check,
          countif(disposition='CALENDAR_PRESENTATION') newly_matched,
          list(distinct disposition order by disposition) states,false eligible
         from positions group by 1,2""")
    check(stats('select count(*),count(distinct (idx,acc)),countif(supported),countif(eligible) from decision')==[[329,329,254,0]],'范围')
    check(stats('select count(*),count(distinct (security_id,d,idx,acc)),countif(eligible) from positions')==[[1340,1340,0]],'影响')
    check(not q("""select 1 from latest a full join panel b using(security_id,d)
         where a.n is distinct from b.n or a.explained<>b.explained+a.newly_matched or a.pending+a.newly_matched<>b.pending
         or a.eligible or b.eligible limit 1""").fetchall(),'旧月守恒')
    return dict(rows=stats("""select disposition,count(*),count(distinct acc),sum(uses),countif(uses>0)
          from decision group by 1 order by 1"""),
        by_month=stats("""select count(*),countif(pending=0),countif(pending>0),countif(latest_check>0),countif(newly_matched>0),
         countif(pending=0 and recent_n>0),sum(pending) from latest join (select security_id,d,recent_n from panel) using(security_id,d)""")[0],
        cases=stats("""select disposition,count(*),count(distinct (security_id,d)),countif(last_period)
        from positions where not date_only group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('列报核对','proof','idx'),('逐键结论','decision','idx,acc'),('实际引用','positions','security_id,d,idx,acc'),('月度范围','latest','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
