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
from issuer_facts_extend import REPORT as EXT,WINDOW,ROLL,EVT
from issuer_period_windows import PACK
from filing_gp_periods import REPORT as REF,DATA as GP
DEST=OUT/'研究输入事实逐项对照'
REPORT=DEST/'跨版期间和金额.json'
POLICY=dict(BASE,目标='核实全体历史毛利资产直接依赖的实报期间、货币、原值和备选，逐行定位日期差异的实际影响。',
 范围='旧155999条原行，所有直接申报与同期间原报修订线索。逐个保留原索引和补查得到的证据。未关联也列出。',
 输入='同一证券ID、实际报告日、申报日和维度的两版输入。保留新旧代码、原报与主档货币、SEC标签与原始位置。',
 判断规则='余额必须为该申报同币种时点值。毛利须匹配本期开始、结束与原币种，不得用其他期间同值替代。财季开始只作线索。同期间多值、多个表单、错期和缺少归属单列。时钟、身份与金额分开。',
 业务边界='财季首日来自同版上一财季结束，非独立证据。季度75至105日与年度350至380日沿用历史期间核对。不同货币不得仅靠等额改写。复用同源证据不提升独立评级。',
 输出='按历史原行和申报号分项比对、所有待查的资产和毛利候选、差异实际引用、使用频次、旧版与新版的币种分歧。',
 独立验收='重读原始归档按申报号、同一表单、在原始数组的位置取出相关事实，重建差异类别、当前及备选版本、逐层检查总数。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'输入 '+str(p));pins[str(p)]=h
    db.execute("set timezone='UTC'")
    for doc,digest,vs in [(EXT,'01a607537485197bd765178684e413b08645fc1765e70eeb52d631fd956bef4c',{'ledger':'申报键覆盖'}),
          (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670',{'links':'已关联','v':'原报及修订','a':'逐月版本'}),
          (PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'b':'输入与季包'}),
          (EVT,'84bebc34a48b661758904421a9a03623f9be1e1d25c49c491339fdda87b2da4d',{'e':'逐键处置'})]:
        pin(doc,digest)
        for name,key in vs.items():
            p=doc.parent/(key+'.parquet');pin(p,read(doc)['files'][p.name]);db.read_parquet(str(p)).create_view(name)
    pin(REF,'877029ff7bc17eab62b90ceccbf2ae8a560d06ed4b270259f080128ff87cafef')
    pin(GP,'03031d3de7faa4b2edb8876f5a247a027b730689cfb3ca8a72063a9b962a6145')
    db.read_parquet(str(GP)).create_view('new0')
    pf=[]
    for f,h in read(EXT)['source'].items():
        if f.endswith('/定位.parquet'):
            pin(Path(f),h);pf.append(f)
    check(len(pf)==32,'事实索引')
    db.read_parquet(sorted(pf)).create_view('fact')
    return pins
def assess(db):
    q=db.execute
    def rows(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table base0 as select b.idx,b.security_id,b.dimension,b.fiscalperiod,b.ticker,b.cik,b.reportperiod,
           b.filed,b.used_count::int uses,nullif(b.assets,'')::decimal(38,8) assets,nullif(b.gp,'')::decimal(38,8) gp,
           b.currency,g.ticker new_code,g.currency new_unit,g.versions,g.previous_period,g.span_days,
           case when g.versions=1 and if(b.dimension='ARQ',g.span_days between 75 and 105,g.span_days between 350 and 380)
           then (g.previous_period::date+1)::varchar end start0,false eligible
       from b join new0 g on g.security_id=b.security_id and g.dimension=b.dimension and g.reportperiod=b.reportperiod
           and g.date=b.filed and g.cik=b.cik""")
    check(rows('select count(*),count(distinct idx),sum(uses),countif(ticker<>new_code),countif(currency<>new_unit) from base0')
          ==[[155999,155999,660964,249,833]],'跨版分母')
    q("""create temp table queries as select l.idx,l.company,l.acc,l.kind,l.filing,l.actual,l.earlier,l.later,l.clock0,
         true linked,l.period,l.end_check,e.decision,e.method
         from links l left join e using(idx,acc)
         union all select v.idx,v.company,v.acc,v.kind,v.filing,v.actual,v.earlier,v.later,v.clock0,
            false,null,'ALTERNATE',null,null from v where not linked""")
    check(rows('select count(*),count(distinct(idx,company,acc)) from queries')==[[163042,163042]],'申报分母')
    q("""create temp table amounts as select f.*,nullif(f.raw_value,'')::decimal(38,8) amount
         from fact f semi join ledger using(cik,acc) where tag in ('Assets','GrossProfit')""")
    check(not q("""select 1 from amounts where not regexp_full_match(raw_value,'-?[0-9]+([.][0-9]{1,8})?') limit 1""").fetchall(),'金额精度')
    q("""create temp table detail as select s.idx,s.company,s.acc,f.* exclude(cik,acc),
         f.unit=b.currency base_unit,f.unit=b.new_unit later_unit,
         f.form_name=s.kind and f.filed_day=s.filing header_ok,
         case when tag='Assets' then f.start_day is null else f.start_day=b.start0 end span_ok,
         f.end_day=b.reportperiod at_input,f.end_day=s.actual at_index,
         if(tag='Assets',b.assets,b.gp)=f.amount number_ok
         from queries s join base0 b using(idx) join amounts f on f.cik=s.company and f.acc=s.acc""")
    q("""create temp table assessed as with counts as (select idx,company,acc,
       count(*) filter(tag='Assets' and base_unit) n_bal,
       count(*) filter(tag='Assets' and base_unit and span_ok and header_ok and at_input) n_input,
       count(*) filter(tag='Assets' and base_unit and span_ok and header_ok and at_index) n_index,
       count(*) filter(tag='Assets' and base_unit and span_ok and header_ok and at_input and number_ok) a_input,
       count(*) filter(tag='Assets' and base_unit and span_ok and header_ok and at_index and number_ok) a_index,
       count(*) filter(tag='GrossProfit' and base_unit and span_ok and header_ok and at_input) n_flow,
       count(*) filter(tag='GrossProfit' and base_unit and span_ok and header_ok and at_input and number_ok) gp_input,
       count(*) filter(tag='Assets' and later_unit and span_ok and header_ok and at_input and number_ok) new_asset,
       count(*) filter(tag='GrossProfit' and later_unit and span_ok and header_ok and at_input and number_ok) new_flow,
       count(*) filter(not header_ok) hdr_conflicts
       from detail group by 1,2,3)
       select s.*,l.state0,k.* exclude(idx,company,acc),b.security_id,b.dimension,b.reportperiod,b.filed,b.uses,
        b.currency<>b.new_unit unit_change,b.new_code<>b.ticker code_change,
        case when s.decision is null then null when s.method is not null then 'PRIOR_COVER'
           when k.n_input>1 or k.n_index>1 then 'AMBIGUOUS'
           when k.a_input=1 and k.a_index=1 then 'BOTH'
           when k.a_input=1 then 'ASSET_INPUT'
           when k.a_index=1 then 'ASSET_INDEX'
           when coalesce(k.n_bal,0)=0 then 'NO_UNIT_BALANCE'
           else 'NO_LINKED_VALUE' end bucket,
        coalesce(k.n_input=1 and k.a_input=1,false) exact_asset,
        coalesce(k.n_flow=1 and k.gp_input=1,false) exact_gp,false eligible
        from queries s join base0 b using(idx) join ledger l on s.company=l.cik and s.acc=l.acc
        left join counts k on k.idx=s.idx and k.company=s.company and k.acc=s.acc""")
    q("""create temp table evidence0 as select d.* from detail d join assessed s using(idx,company,acc)
         where s.decision is not null or s.unit_change or s.code_change""")
    q("""create temp table by_input as with total as (
          select idx,countif(linked) linked_n,countif(linked and exact_asset) asset_matches,
          countif(linked and exact_gp) flow_matches,countif(linked and exact_asset and exact_gp) both_matches,
          countif(not linked and exact_asset and exact_gp) alternate_matches,
          countif(linked and new_asset>0 and new_flow>0) new_unit_matches
          from assessed group by 1)
        select b.*,p.* exclude(idx) from base0 b left join total p using(idx)""")
    q("""create temp table old_refs as select h.idx,h.company,h.acc,h.bucket,h.exact_asset,h.exact_gp,h.security_id,
            a.d,a.last_period,a.cutoff,a.revised_before,a.original_before,a.linked_n,h.later<a.cutoff and h.earlier<a.cutoff timely,
            false eligible from assessed h join a using(idx,security_id)
            where h.bucket is not null and h.bucket<>'PRIOR_COVER'""")
    check(rows('select count(*),count(distinct idx),count(distinct (idx,d)),count(distinct(security_id,d)),countif(eligible) from old_refs')==
        [[988,213,988,736,0]],'实际观察')
    check(rows('select count(*),count(distinct(idx,company,acc)),countif(eligible) from assessed')==[[163042,163042,0]],'候选')
    return dict(pending=rows("""select bucket,count(*),countif(uses>0),sum(uses),countif(exact_gp)
         from assessed where bucket is not null group by 1 order by 1"""),
       keys=rows("""select count(*),countif(asset_matches>0),countif(flow_matches>0),countif(both_matches>0),
        countif(alternate_matches>0),countif(linked_n is null or linked_n=0) from by_input""")[0],
       currency=rows("""select new_unit,count(*),sum(uses),countif(both_matches>0),countif(new_unit_matches>0)
         from by_input where currency<>new_unit group by 1 order by 1"""),
       monthly=rows("""select bucket,count(*),count(distinct (security_id,d)),countif(last_period),
             countif(revised_before>0),countif(timely) from old_refs group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('逐输入','by_input','idx'),('逐申报','assessed','idx,company,acc'),('风险原值','evidence0','idx,company,acc,taxonomy_ns,tag,unit,position_idx'),('旧引用','old_refs','idx,d,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
