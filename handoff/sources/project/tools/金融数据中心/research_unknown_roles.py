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
from research_month_notices import REPORT as NOTE,UN,CAL,ROOT,lookup,sources,gzip,csv
from research_product_classes import FROM
from issuer_spells import REPORT as SPELL
from sec_class_ledger import table
DEST=OUT/'原资格未知证券与前身'
REPORT=DEST/'申报与历史主体分段.json'
POLICY=dict(BASE,目标='给全体未知观察附上早于判定日的申报线索，识别需要区分前身的普通股；逐项核对CGRO与INVZ。',
 范围='全部原未知、其2401个证券代码区间、CTAC等十个缺口案例，CGRO独立追踪至合并前最后交易日。',
 输入='原未知时钟、SEC结构化申报证券类别及申报日主体、发行人原公告、年度季度及合并申报。两种SEC资料不视为独立第三方。',
 判断规则='同一证券号、代码、历史时段内按严格早于判定日取最近申报日；同时有多个类别或主体保留冲突，不使用后续主体代替。没有上一日证据即缺证。单独统计日后更正，禁止用作时点特征。',
 业务边界='该表仅提供定向复核，申报日不等于到达时刻。股类登记不证明交易连续性或当日资格。CGRO历史发行人仅限旧代码，不外推到单位、权证、合并后代码或会计口径。',
 核验依据='发行人原文件的同一表行、前后有效时间和佐证材料，反向申报索引、Form 4交易人所报发行人。保留源行位置和申报号。',
 输出='区间内可定位申报、逐观察证据类型、前身疑点与调整候选、控制日期。',
 独立验收='原未知全量重建，按日期及证券独立找前序证据，核对首尾端与同日不得越界，另读原件验证合并。')
CG=["1799611/000121390020015154/ea123128-8k_collectivegrowth.htm","1799611/000121390020020642/f10q0620_collectivegrowth.htm","1799611/000121390020037170/f10q0920_collectivegrowth.htm","1799611/000121390021019988/f10k2020_collectivegrowth.htm","1799611/000119312521108884/d141161d8k.htm","1799611/000119312521108884/d141161dex991.htm"]
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',
       [('历史区间','h0'),('未知状态','u')]),
      (NOTE,'298d1ba2f09adff7a8528fb6f75eb43014a7de49b5cab9649f8fed5ba81c41cc',[('缺口交叉','traces')]),
      (FROM,'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910',[('反向全表','inv')]),
      (SPELL,'89d60f2ebff6a0df3f71e7bebf6996c5472f4fcf623e8eedc374a2b74ecf01b5',[('申报代码日','idf')])])
    for p in [RECEIPT,PACKAGE,CAL]:
        pins[str(p)]=sha(p);check(pins[str(p)]==read(NOTE)['source'][str(p)],p.name)
    with ZipFile(PACKAGE) as z:
        listing=lookup(z,1799611)
        by_path={r:(d,k,t) for d,k,j,r,t in listing}
    forms=[];records=[]
    for r in CG:
        p=ROOT/r;m=p.with_suffix('.htm.json')
        pins[str(p)]=sha(p);pins[str(m)]=sha(m)
        check(read(m)['sha256']==sha(p) and read(m)['url']=='https://www.sec.gov/Archives/edgar/data/'+r,'原件')
        x=clean(p.read_text())
        if r==CG[-1]:
            check(r.split('/')[:2]==CG[-2].split('/')[:2] and p.name in (ROOT/CG[-2]).read_text() and
             'under the ticker symbols “INVZ” and “INVZW” on April 6, 2021' in x and 'Collective Growth Corporation' in x,'新代码')
            continue
        day,k,t=by_path[r];forms.append(k)
        for sym,kind in [('CGRO','Class A common stock'),('CGROU','Units'),('CGROW','Redeemable warrants')]:
            row,=table(p,sym)
            check(row['title'].lower().startswith(kind.lower()) and 'nasdaq' in row['market'].lower() and len(row['raw_lines'])==1,'证券同排')
            records.append((sym,day,k,t,r,row['title'],row['market'],row['index'],row['raw_lines'][0]))
        if r==CG[-2]:
            check('was suspended at 4:00 p.m. on April 5, 2021' in x and 'Collective Growth' in x and 'Innoviz' in x,'终止')
    check(forms==['8-K','10-Q','10-Q','10-K','8-K'],'前身文件')
    q("""create temp table proof as select unnest(?) sym,unnest(?) dt,unnest(?) form0,unnest(?) accepted,unnest(?) rel,unnest(?) title0,
       unnest(?) mkt,unnest(?) html_row,unnest(?) line0""",[list(x) for x in zip(*records)])
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table events0 as select h.id,h.sym,h.lo,h.hi,h.cik,x.day0::varchar filed,x.company,x.adsh,x.anchor,x.form,x.title0,x.venue0,
        x.status0,x.id_state,x.inconsistent,
        case when x.status0<>'TRIPLE' or x.inconsistent or x.venue0 is distinct from 'NASDAQ' then 'CHECK'
         when regexp_matches(lower(x.title0),'depositary|depository|\\badr[s]?\\b|\\bads[s]?\\b') then 'DEPOSITARY'
         when regexp_matches(lower(x.title0),'\\bunits?\\b') then 'UNIT'
         when regexp_matches(lower(x.title0),'warrant|right|prefer|note|debt|bond') then 'CHECK'
         when x.kind0='COMMON_HINT' and regexp_matches(lower(x.title0),'common stock|ordinary share|common share') then 'SHARE'
         else 'CHECK' end kind
        from h0 h join inv x on h.sym=x.sym0 and x.day0::varchar>=h.lo and x.day0::varchar<=h.last0""")
    q("""create temp table names as select id,sym,lo,filed,count(*) n,
      if(count(distinct company)=1 and count(company)=count(*),min(company),null) issuer,
      if(count(distinct kind)=1,min(kind),'MIXED') role0
      from events0 group by all""")
    q("""create temp table filingdays as select h.id,h.lo,h.sym,x.dt::varchar when0,
       if(count(distinct x.issuer)=1,min(x.issuer),null) second_cik,count(*) parties
       from h0 h join idf x on x.sym=h.sym and x.dt::varchar between h.lo and h.last0
       where x.usable and x.originals>0 group by all""")
    q("""create temp table prior0 as select u.id,u.sym,u.lo,u.asof_day,a.filed,a.issuer,a.role0,a.n from
       (select distinct id,sym,lo,asof_day from u) u asof left join names a
       on u.id=a.id and u.lo=a.lo and u.sym=a.sym and u.asof_day>a.filed""")
    q("""create temp table prior1 as select p.*,a.when0,a.second_cik,a.parties from prior0 p asof left join filingdays a
       on p.id=a.id and p.lo=a.lo and p.sym=a.sym and p.asof_day>a.when0""")
    q("""create temp table diagnosis as select u.id,u.sym,u.lo,u.d,u.asof_day,u.monthly,u.why,u.separated,
       p.filed,p.issuer,p.role0,p.when0,p.second_cik,
       case when (p.when0 is not null and p.second_cik is null) or (p.filed is not null and p.issuer is null)
             or (p.issuer<>p.second_cik) then 'CONFLICT'
         when p.filed is null then if(p.when0 is null,'NO_PRIOR','ISSUER_ONLY')
         when p.role0='SHARE' and p.issuer<>u.cik then 'OTHER_ISSUER_SHARE'
         when p.role0='SHARE' and p.issuer=u.cik then 'MATCH_SHARE'
         when p.role0 in ('DEPOSITARY','UNIT') then p.role0 else 'CHECK' end route0,false eligible
       from u join prior1 p using(id,sym,lo,asof_day)""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(filed>=asof_day or when0>=asof_day or eligible)
       from diagnosis""")==[[1208922,1208922,0]],'无后见')
    q("""create temp table cg0 as select u.id,u.sym,u.d,u.monthly,u.asof_day,u.cik current_cik,u.why,
       '0001799611' original_cik,'CLASS_A_COMMON' historical_class,
       (select max(accepted) from proof p where p.sym='CGRO' and p.dt<u.asof_day) prior_record,
       (select min(accepted) from proof p where p.sym='CGRO' and p.dt>=u.asof_day) later_support,
       u.asof_day='2021-04-05' end_session,d.second_cik,false arrival_proven,false eligible
       from u join diagnosis d using(id,d,monthly,asof_day)
       where u.id=631097 and u.sym='CGRO' and u.lo='2020-07-01' and u.hi='2021-04-06'
       and u.cik='0001835654' and u.asof_day between '2020-07-01' and '2021-04-05'""")
    check(facts("""select count(*),countif(monthly),countif(prior_record is null or later_support is null or second_cik<>original_cik),
       countif(end_session) from cg0""")==[[200,9,0,1]],'前身')
    q("""create temp table type_groups as select id,sym,lo,route0,countif(monthly) month_n,countif(not monthly) day_n,
       min(asof_day) first0,max(asof_day) last0 from diagnosis group by all""")
    return dict(unknown=facts("select route0,countif(monthly),countif(not monthly) from diagnosis group by all order by 1"),
      separated=facts("""select route0,count(distinct id),countif(monthly),countif(not monthly) from diagnosis
       where separated and why='UNKNOWN_FOREIGN_CERTIFICATE_TYPE' group by all order by 1"""),
      cg=facts('select count(*),countif(monthly),countif(second_cik=original_cik) from cg0'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('前身登记原行','proof','rel,html_row'),('原主体核查','cg0','d,monthly'),('申报信息','events0','id,lo,filed,adsh,anchor,title0,venue0,company'),('申报日主体','filingdays','id,lo,when0'),('原未知逐键','diagnosis','id,d,monthly'),('分组汇总','type_groups','id,lo,route0')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
