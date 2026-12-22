"""Resolve product-risk evidence without extending ticker matches across securities or applying retroactive filters."""
from research_exchange_reverse import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
   connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as PRIOR,DEST as SRC,inputs)
from research_venue import lookup,PACKAGE,RECEIPT
from window_exceptions import RAW
from review_amounts import clean
from zipfile import ZipFile
from datetime import datetime
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'证券类别隔离'
REPORT=DEST/'产品与同码风险.json'
POLICY=dict(BASE,目标='识别被当前普通股角色掩盖的单位证券、存托凭证、同码新旧主体。保留交易所日期与发行人申报的独立证据。',
 范围='全体原观察键。查原时段代码、状态名称、分离事件及五位U尾线索。固定取证为IRAAU和GIGGU，IRAA与GIG作普通股对照，另取同日多事件案例。',
 输入='D002及D007、交易所反查、证券历史区间、SEC受理索引及6份8-K原件。',
 判断规则='市场文字风险仅命中同日同码的历史区间。精确日期证据与区间内潜在影响分开。单位分离另查。仅代码后缀不改变资格。已确认的产品冲突不得作为普通股。所有建议仅用于事后审核。',
 输出='逐观察风险、原页行对应、SEC证据字段位置、旧主档、直接和扩展范围。时间缺口及股票类型不自动放行。',
 业务边界='上市时的单位与后续分离股票不可直接串联。同一代码换主体需独立复审。文档日期不能替代接收时间或历史供应商送达。',
 独立验收='直接复读交易所HTML表格、SEC原始封面及完整键，反例包括晚报、异主体、同码接续和未分类。核实命中及阴性对照。',
 完成条件='只对有明确对象与时间的证据提出隔离，保留全部旧观察。其余作为待核线索。')
keys=['1831874/000110465924092850/tm2422696d1_8k.htm','1831874/000110465924098578/tm2423576d1_8k.htm','2078416/000110465925121239/tm2533349d1_8k.htm','1127371/000119312524085373/d815127d8k.htm','2007919/000110465924066645/tm243190d19_8k.htm','2023730/000119312524212131/d890800d8k.htm']
DIG=['33f8309fae41940dbf60ce6ab657c9eedcd3eab33cd56ac30a55edb3c1d899da',
'a9ea91871460a2e8b75e21059f94b75484f4ade3a9a4b37dd5e07f6047187337',
'e6794b623889395fe0481f6b81ef530aa68050717dc9ef6cb42668c178e4e047',
'c2e0497b2f523d84c8410b54401a70376d91697d688fb5aae52979633c4a01f9',
'745649f35205f31b419fdd385746917eae2d4ca2e42a0e1be435ee06707e0d7f',
'8146cfe6e151803b1311d055f57bea956edcc0c4b00f7df25e9a2d4898323db2']
TERMS=[['Units, each consisting of one share','Redeemable Warrant IRAAU','per share IRAA The Nasdaq'],
 ['Redeemable Warrant IRAAU','per share IRAA The Nasdaq','open of business on September 6, 2024'],
 ['Stock LLYVA','Stock LLYVK','“LLYVA” and “LLYVK” on December 16, 2025'],
 ['value CWBC NASDAQ','“CWBC” as the new trading symbol'],
 ['Inhibrx Biosciences, Inc.','Inhibrx, Inc., a Delaware corporation','completed the distribution of 92%'],
 ['Units, each consisting of one Class A','redeemable warrant GIGGU','par value GIG The Nasdaq']]
def bind(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'来源变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'37ff56dd02dc63982101ed93c507eac862bce4088d9b09b15b9728229f1f69dc')
    f=SRC/'市场交集.parquet';add(f,read(PRIOR)['files'][f.name]);db.read_parquet(str(f)).create_view('linked')
    add(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    add(PACKAGE,read(RECEIPT)['digest'])
    refs=[]
    with ZipFile(PACKAGE) as z:
        for rel,h,terms in zip(keys,DIG,TERMS,strict=True):
            cik=int(rel.split('/')[0]);p=RAW/rel;r=p.with_suffix('.htm.json')
            add(p,h);meta=read(r);add(r,sha(r))
            check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and meta['sha256']==h
                and meta['bytes']==p.stat().st_size,'SEC原件')
            item,=[row for row in lookup(z,cik) if row[3]==rel]
            check(item[1]=='8-K' and datetime.fromisoformat(item[4]).utcoffset() is not None,'申报')
            text=clean(p.read_text(errors='replace'))
            refs.append(dict(cik=cik,filing=list(item),positions={t:text.index(t) for t in terms},source=meta['url']))
    return pins,refs
def route(db,refs):
    q=db.execute
    q("""create temp table product as select distinct id,sym,lo,hi,asof_day,window_start,page,line_no,issuer,event_type,
       case when regexp_matches(issuer,'(^|[^A-Za-z])Units?([^A-Za-z]|$)','i') then 'UNIT'
         when regexp_matches(issuer,'(^|[^A-Za-z])(Depositary|Depository)([^A-Za-z]|$)','i') then 'DEPOSITARY'
         when regexp_matches(issuer,'(^|[^A-Za-z])(Rights?|Warrants?|Preferred|ETF)([^A-Za-z]|$)','i') then 'OTHER'
         else null end product_hint from linked where product_hint is not null""")
    q("""create temp table exam as select p.id,p.d,p.monthly,p.asof_day,p.cutoff_utc,p.a_state,p.b_state,
      i.sym,i.lo,i.hi,m.cik,m.ticker,m.categories, length(i.sym)=5 and ends_with(i.sym,'U') suffix_hint
      from panel p left join intervals i on i.id=p.id and i.lo<=p.asof_day and p.asof_day<i.hi
      left join master m on m.permaticker=p.id and m.price_role='stocks'""")
    check(q('select count(*),count(distinct(id,d,monthly)),countif(sym is null) from exam').fetchall()==[(7612689,7612689,8)],'观察键')
    q("""create temp table sep as select distinct ticker,contraticker sym,date sep_day from acts
      where action='spacunitseparation'""")
    q("""create temp table risk as with r as (select id,sym,lo,hi,
       string_agg(distinct product_hint,',' order by product_hint) product_hints from product group by all),
       s as (select distinct id,i.sym,i.lo,i.hi from intervals i join master m on m.permaticker=i.id
         join sep on sep.ticker=m.ticker and sep.sym=i.sym and sep.sep_day=i.hi),
       k as (select distinct id,sym,lo,hi,asof_day from product),
       diag as (select e.*,r.product_hints,s.id is not null before_separation,k.id is not null exact_market_day,
       case when e.sym is null then 'NO_ID' when k.id is not null then 'MARKET_DAY'
         when r.id is not null then 'INTERVAL_REVIEW' when s.id is not null then 'PRE_SEPARATION'
         when e.suffix_hint then 'SUFFIX_ONLY' end reason
       from exam e left join r using(id,sym,lo,hi) left join s using(id,sym,lo,hi)
         left join k using(id,sym,lo,hi,asof_day))
       select *,false eligible from diag where reason is not null""")
    q("""create temp table cases as select r.*,case when sym='IRAAU' then 0 else 5 end filing_no,
       case when sym='IRAAU' then ? else ? end accepted_at,
       cast(accepted_at as timestamptz)<=cast(cutoff_utc as timestamptz) sec_before_cutoff,
       'UNIT_NOT_STANDALONE_COMMON' finding from risk r where exact_market_day and product_hints='UNIT'
       and ((sym='IRAAU' and cik='0001831874' and id=635279) or
       (sym='GIGGU' and cik='0002023730' and id=642279))""",[refs[i]['filing'][4] for i in [0,5]])
    check(q("""select count(*),countif(sec_before_cutoff),countif(eligible) from cases""").fetchall()==[(4,1,0)],'受理时刻')
    return [list(r) for r in q("""select reason,count(*),count(distinct id),countif(monthly),countif(a_state='PRESENT'),
        countif(b_state in ('FINITE','PRESENT')) from risk group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,refs=bind(db);stats=route(db,refs)
        files=persist(db,Path(tmp),[('产品来源','product','id,asof_day,page,line_no'),
          ('潜在影响','risk','id,d,monthly'),('单位对照','cases','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['reason','n','ids','monthly','a_available','b_available'],
           sec=refs,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
