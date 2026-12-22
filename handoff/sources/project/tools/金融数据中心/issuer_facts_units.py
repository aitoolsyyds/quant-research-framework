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
from issuer_facts_scan import REPORT as MATCH,EXT,WINDOW,PACK
from filing_currency_replay import PROOF as CURRENCY,REPORT as PAST
DEST=OUT/'财报原单位与观察影响'
REPORT=DEST/'原币与实际引用.json'
POLICY=dict(BASE,目标='按披露原币查资产和毛利，分开行情币种、名册币种与实际报表单位。控制历史四季窗口的跨币种风险。',
 范围='全部155999个原行、申报及原报修订备选，全部旧历史输入引用和月末窗口。只按旧分支反查，不改选报次序。',
 输入='历史证券ID、行情主档与财报主档、当期财务分区、申报实报期间、两批事实索引、旧计算引用链。',
 判断规则='选择同一申报、表单、提交日、实际起止期及合并标准标签，不按价格币种、金额相等或名册筛选事实。每字段有唯一标签才列明单位与金额。多份申报不自动选择。逐月查四季毛利及末期资产单位。',
 业务边界='不按汇率改原值。金额相等不是单位依据。单位一致不证明历史主体、供应商可用时间、分类或数值均正确。新线索不改输入和用途资格。',
 输出='逐个原行及申报金额单位证据、全部月度输入、按用途汇总与多币种冲突。原主档变更或原文修订需重新核对全部依赖。',
 独立验收='复核原始历史主档，按永久身份、维度、申报日与日期唯一对账；以原始JSON按位置回查争议字段，独立重建月度引用。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    db.execute("set timezone='UTC'")
    for doc,h,vs in [(MATCH,'b1318b8127d3434149fde747ba7facb1f59ac49221c82416e2c551c8802b6065',{'s':'逐输入','c':'逐申报'}),
        (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670',{'a':'逐月版本'}),
        (PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'old':'输入与季包'})]:
        pin(doc,h)
        for v,n in vs.items():
            p=doc.parent/(n+'.parquet');pin(p,read(doc)['files'][p.name]);db.read_parquet(str(p)).create_view(v)
    pin(PAST,'3d540f9c02bd72745e47584ce71af7795b1a7ac9de291feb5c3106b4cea4c363')
    pin(CURRENCY,'0ca3c500d1292c15b4249d8660566969631a5409ba8c9aa707b3167f556c519c')
    src,=[Path(p) for p in read(PAST)['files'] if p.endswith('/security_master_native.csv')]
    pin(src,read(PAST)['files'][str(src)])
    db.execute("create temp table price as select * from read_csv(?,header=true,all_varchar=true)",[str(src)])
    folder=O/'02_标准化数据'
    master=folder/'tickers'/V/'data.parquet'
    pin(master,'951602af0f8b358005817a7f562b057c489ee9c13f0910fae9c3ded897938063')
    db.read_parquet(str(master)).create_view('master')
    manifest=folder/'fundamentals'/V/'manifest.json'
    pin(manifest,'c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c')
    paths=read(manifest)['files']
    for p,h in paths.items():pin(Path(p),h)
    db.read_parquet(sorted(paths),hive_partitioning=False).create_view('fund')
    files=[]
    for p,h in read(MATCH)['source'].items():
        if p.endswith('/定位.parquet'):pin(Path(p),h);files.append(p)
    check(len(files)==32,'事实分区')
    db.read_parquet(sorted(files)).create_view('f')
    return pins

def assess(db):
    q=db.execute
    def rows(sql):return [list(x) for x in q(sql).fetchall()]
    q("""create temp table compared as select s.idx,s.security_id,s.ticker,s.new_code,s.cik,s.dimension,s.fiscalperiod,
         s.filed,s.reportperiod,s.start0,s.uses,s.gp,s.assets,s.currency price_ccy,s.new_unit directory_ccy,
         t.fxusd,t.revenue,t.revenueusd,s.ticker<>s.new_code code_shift,s.currency<>s.new_unit currency_gap,false eligible
         from s join price p on s.security_id=p.security_id and s.ticker=p.ticker and p."table"='stocks' and p.currency=s.currency
         join master m on 'SHARADAR:'||m.permaticker=s.security_id and m.ticker=s.new_code
            and m."table"='fundamentals' and m.currency=s.new_unit
         join fund t on t.ticker=s.new_code and t.dimension=s.dimension and t.date=s.filed and t.reportperiod=s.reportperiod
         join old o on o.idx=s.idx and o.gp=t.gp and o.assets=t.assets and o.revenue=t.revenue and o.cor=t.cor""")
    check(rows('select count(*),count(distinct idx),countif(code_shift),countif(currency_gap) from compared')==
       [[155999,155999,249,833]],'永久身份与原值')
    q("""create temp table raw as select c.idx,c.company,c.acc,f.taxonomy_ns,f.tag,f.position_idx,f.unit,f.start_day,f.end_day,
         f.raw_value,cast(f.raw_value as decimal(38,8)) value0
         from c join compared s using(idx) join f on f.cik=c.company and f.acc=c.acc and f.form_name=c.kind
            and f.filed_day=c.filing and f.end_day=s.reportperiod
         where (f.tag='Assets' and f.start_day is null) or (f.tag='GrossProfit' and f.start_day=s.start0)""")
    q("""create temp table tested as with item as (
         select idx,company,acc,countif(tag='Assets') na,countif(tag='GrossProfit') ng,
           min(unit) filter(tag='Assets') ua,min(unit) filter(tag='GrossProfit') ug,
           min(value0) filter(tag='Assets') va,min(value0) filter(tag='GrossProfit') vg
           from raw group by 1,2,3)
         select c.idx,c.company,c.acc,c.linked,c.kind,c.filing,c.clock0,c.earlier,c.later,c.end_check,c.bucket,
         coalesce(na,0) assets_n,coalesce(ng,0) gross_n,
         if(na=1,ua,null) assets_ccy,if(ng=1,ug,null) gross_ccy,
         if(na=1,va,null) reported_assets,if(ng=1,vg,null) reported_gp,
         if(na=1,va=s.assets,null) same_assets,if(ng=1,vg=s.gp,null) same_gp,
         c.exact_asset,c.exact_gp,false eligible
         from c join compared s using(idx) left join item using(idx,company,acc)""")
    q("""create temp table evidence as with cnt as (
         select idx,count(*) n from tested where linked group by 1)
         select b.*,coalesce(c.n,0) linked_count,t.acc,t.company,t.kind,t.filing,t.clock0,t.earlier,t.later,t.bucket,
         t.assets_ccy,t.gross_ccy,t.same_assets,t.same_gp,t.assets_n,t.gross_n,t.exact_asset,t.exact_gp,
         case when c.n is null then 'NO_LINK' when c.n>1 then 'MULTIPLE'
            when t.assets_n>1 or t.gross_n>1 then 'MULTIPLE_FACTS'
            when t.assets_n=0 or t.gross_n=0 then 'INCOMPLETE'
            when t.assets_ccy<>t.gross_ccy then 'UNIT_CONFLICT'
            when t.same_assets and t.same_gp then 'BOTH_AMOUNTS'
            else 'AMOUNT_REVIEW' end state0
         from compared b left join cnt c on c.idx=b.idx left join tested t on t.idx=b.idx and t.linked and c.n=1""")
    q("""create temp table positions as select a.idx,a.security_id,a.d,a.route,a.cutoff,a.last_period,e.gross_ccy,
        if(a.last_period,e.assets_ccy,null) denom_ccy,e.same_gp,if(a.last_period,e.same_assets,null) denom_match,
        e.currency_gap,e.code_shift,e.state0,e.clock0,e.earlier<a.cutoff and e.later<a.cutoff within_time,
        e.company=e.cik same_issuer,e.bucket,a.revised_before,a.linked_amended,false eligible
        from a join evidence e using(idx,security_id)""")
    q("""create temp table months as with tmp as (
        select security_id,d,route,count(*) n,countif(last_period) denoms,count(gross_ccy) labeled,
        count(distinct gross_ccy) units,min(gross_ccy) example_ccy,min(denom_ccy) denominator,
        countif(same_gp) aligned_gp,countif(denom_match) aligned_asset,
        countif(currency_gap) risk_ccy,countif(code_shift) changed_code,
        countif(bucket is not null and bucket<>'PRIOR_COVER') date_risk,
        countif(within_time and clock0='SAME' and same_issuer) on_time_same_master,
        countif(revised_before>0) revision_before,countif(linked_amended>0) amended
        from positions group by 1,2,3)
        select *,case when units>1 or (denominator is not null and example_ccy<>denominator) then 'MIXED'
             when denominator is null or labeled<>n then 'MISSING_UNIT'
             when aligned_asset=1 and aligned_gp=n then 'MATCH'
             else 'AMOUNT_REVIEW' end unit_state,false eligible from tmp""")
    check(rows('select count(*),count(distinct idx),sum(uses) from evidence')==[[155999,155999,660964]],'逐原行')
    check(rows("""select count(*),count(distinct(idx,company,acc)) from tested""")==[[163042,163042]],'逐件')
    check(rows("""select count(*),count(distinct (security_id,d)),sum(n),countif(denoms<>1 or n<>if(route='ARQ',4,1)),
         countif(eligible) from months""")==[[210700,210700,660964,0,0]],'窗口')
    return dict(rows=rows("""select state0,count(*),sum(uses),countif(currency_gap) from evidence group by 1 order by 1"""),
       distinct_units=rows("""select price_ccy,directory_ccy,assets_ccy,gross_ccy,count(*),sum(uses)
         from evidence where currency_gap and state0='BOTH_AMOUNTS' group by all order by 1,2,3,4"""),
       exposure=rows("""select unit_state,count(*),countif(risk_ccy>0),countif(changed_code>0),
            countif(date_risk>0),countif(amended>0),countif(on_time_same_master=n) from months group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('事实原值','raw','idx,company,acc,tag,taxonomy_ns,unit,position_idx'),('申报原币','tested','idx,company,acc'),('原行单位','evidence','idx'),('窗口引用','positions','idx,d'),('证券月','months','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
