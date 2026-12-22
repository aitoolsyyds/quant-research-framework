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
from sec_unit_batch import receipt,result,NAMES
from research_separation_axis import sources,CAL,csv,gzip
from research_panel import FILES,RESULT
from research_exchange_reverse import REPORT as EXT
from research_usage_coverage import REPORT as COV
from research_quality import COVERAGE
from sec_label_union import FIX
from collections import defaultdict
from form13_times import verify_package
REV=receipt(NAMES)
RH='808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'
from venue_acceptance import REPORT as VTIME
VH='994e0513702d4081e93555cdc6e0a4c0dd253d52f4cf5e72933634bbaba3109c'
from venue_acceptance_check import REPORT as REVIEW
AUDIT='bf4986a2458e21e1e0285cc159f188c12af31006915686b5798e48ede77bc737'
def bind(db):
    pins={}
    sources(db,pins,[(REV,RH,[('反向全表','inv')]),(VTIME,VH,[('全部申报时钟','ts')]),
      (REVIEW,AUDIT,[('时钟差异','except0')]),
      (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','adjust')]),
      (EXT,'37ff56dd02dc63982101ed93c507eac862bce4088d9b09b15b9728229f1f69dc',[('市场交集','market')]),
      (COV,COVERAGE,[('池外待核','extra')])])
    def pin(p,h):
        check(sha(p)==h,'输入漂移 '+p.name);pins[str(p)]=h;return str(p)
    db.execute("set timezone='UTC'")
    db.read_parquet(pin(FILES/'periods.parquet','acf1b071c37eaee33f4f73bee6ff2d527f0cc439b40eca0f925c56f67ca23262')).create_view('periods')
    paths=[]
    for year,h in read(Path(pin(RESULT,'2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262')))['parts'].items():
        folder=RESULT.parent/year
        paths.append(pin(folder/'输入状态.parquet',read(Path(pin(folder/'摘要.json',h)))['file']))
    db.read_parquet(paths,hive_partitioning=False).create_view('base')
    db.execute("""create temp table pi as select split_part(security_id,':',2)::int id,valid_from lo0,valid_to hi0,
        symbol_hint sym,coalesce(nullif(exchange_hint,''),last_venue) mkt,issue,segment,transition from periods""")
    db.execute("""create temp table cal as select distinct d,monthly,asof_day,cutoff_utc::timestamptz cut from base""")
    check(db.execute("select count(*),count(distinct (d,monthly)),count(distinct asof_day),count(distinct cut) from cal").fetchall()==[(2898,2898,2766,2766)],'日历')
    return pins
DEST=OUT/'证券场所受理定位'
REPORT=DEST/'当日与在先申报.json'
POLICY=dict(BASE,目标='把原始申报的秒级时刻、证券类别与当期市场逐段对齐，以实际截止寻找本段最后一次可定位的登记。',
 范围='三十包全部证券线索、原日月观察、池外未知与新增资格；仅研究输入检查，含所有缺口。',
 输入='申报时钟双版复核、历史市场区间、原观察、调整集合及交易所状态。',
 业务边界='只核SEC登记信息与受理。同主体证券状态并非连续或已发布事实。在先披露不代替当日上市或供应商时钟。事后异常不能作为特征。',
 判断规则='主体、时段、代码严格匹配。双版一致的申报按截止严格向后查询最近一件。只要出现新申报且类型或市场待查，不退回更早的有利记录。单列同秒多件和当日跨界。',
 容差='纽约本地日匹配实际区间，时间按秒，左闭右开；同一截止日两种频率单独计数。',
 输出='申报证据号、按时钟及区间定位的独立日期、与旧池及池外待核的关联，历史版本时点待复核另列。',
 核验依据='按原文申报号和锚点回查，不改旧池状态。时间合格只代表两份受理索引与分钟登记一致。',
 独立验收='按另一种算法重建所有决策日期的最近证据，复核同秒、跨日、跨代码、盘后及交叉集合。')
def init(db):return bind(db)
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    def empty(s):check(not q(s+' limit 1').fetchall(),s[:72])
    empty("select * from pi qualify lag(hi0) over(partition by id order by lo0)>lo0")
    empty("select * from ts t full join except0 e using(adsh) where (t.timing<>'MATCH')<>(e.adsh is not null) or t.adsh is null")
    q("""create temp table signals as select i.id,i.day0::varchar dt,i.sym0 sym,i.adsh,i.anchor,i.company,i.title0,
      i.venue0,i.kind0,i.finding,i.inconsistent,i.market_a,i.market_b,p.lo0,p.hi0,p.mkt,p.issue,
      t.timing,t.prior_state,t.prior_at,t.public_at as latest_index_at,t.cross_cut,t.cutoff,
      case when t.timing='MATCH' then t.public_at end stamp0,
      case when i.venue0='NONE' then 'NO_VENUE'
         when i.venue0<>'NASDAQ' then 'OTHER_VENUE'
         when i.kind0<>'COMMON_HINT' then 'TITLE_REVIEW'
         when i.inconsistent or p.issue<>'' or p.mkt<>'NASDAQ' or i.market_b<>'NASDAQ' then 'CHAIN_REVIEW'
         else 'NASDAQ_COMMON_HINT' end type0
      from inv i join ts t on i.adsh=t.adsh and i.company=t.company and i.day0=t.day0
      join pi p on p.id=i.id and i.sym0=p.sym and i.day0::varchar>=p.lo0 and i.day0::varchar<p.hi0
      where i.id_state='MATCH'""")
    check(facts("select count(*),count(distinct(adsh,anchor)),countif(stamp0 is not null and (stamp0 at time zone 'America/New_York')::date<>dt::date) from signals")==[[457304,457304,0]],'线索')
    q("""create temp table points as with ob as (
       select id,lo0,dt,stamp0,count(*) filings,count(distinct adsh) docs,count(distinct type0) types,
         if(types=1,min(type0),'MIXED') kind, countif(prior_state='NOT_PAIRED') newly_paired
       from signals where stamp0 is not null group by 1,2,3,4)
       select row_number() over(order by id,lo0,stamp0)::integer ref,* from ob""")
    q("""create temp table origins as select id,dt,count(*) lines,countif(timing<>'MATCH') disputed,
         countif(cross_cut) cross_n,countif(stamp0>=cutoff) late_n,countif(stamp0<cutoff) early_n,
         countif(stamp0<cutoff and type0='NASDAQ_COMMON_HINT') aligned_n,
         countif(stamp0<cutoff and type0<>'NASDAQ_COMMON_HINT') other_n
         from signals group by 1,2""")
    q("""create temp table keyed as with u as
        (select id,asof_day,false outside0 from base where not monthly
         union all select id,asof_day,true from extra where not monthly)
        select u.id,u.asof_day,u.outside0,cal.cut,p.lo0,p.hi0,p.sym,p.mkt,p.issue
        from u join cal on not cal.monthly and u.asof_day=cal.asof_day
        left join pi p on u.id=p.id and u.asof_day>=p.lo0 and u.asof_day<p.hi0""")
    check(facts("select count(*),count(distinct(id,asof_day)) from keyed")==[[8421227,8421227]],'唯一证券日')
    q("""create temp table dates0 as select k.id,k.asof_day,k.outside0,k.lo0,k.cut,p.ref,
      case when k.lo0 is null then 'NO_INTERVAL' when p.ref is null then 'NO_PRIOR'
        when p.dt=k.asof_day then 'SAME_SESSION' else 'EARLIER_ONLY' end rel,
      p.kind,coalesce(o.disputed,0)::int disputed,coalesce(o.cross_n,0)::int cross_n,
      coalesce(o.late_n,0)::int late_n,coalesce(o.early_n,0)::int early_n,coalesce(o.aligned_n,0)::int aligned_n,
      coalesce(o.other_n,0)::int other_n
      from keyed k asof left join points p on k.id=p.id and k.lo0=p.lo0 and k.cut>p.stamp0
      left join origins o on o.id=k.id and o.dt=k.asof_day""")
    empty("""select * from dates0 d join points p using(ref) where d.id<>p.id or d.lo0<>p.lo0 or p.dt>d.asof_day
       or p.stamp0>=d.cut""")
    empty("select * from dates0 where (early_n>0)<>(rel='SAME_SESSION')")
    q("""create temp table audit as select d.id,c.d,c.monthly,d.asof_day,d.outside0,d.ref,d.rel,d.kind,d.disputed,d.cross_n,
      d.late_n,d.early_n,d.aligned_n,d.other_n,ax.id is not null adjustment,m.id is not null exchange_hint,
      coalesce(m.urgent,false) urgent,false eligible from dates0 d join cal c on d.asof_day=c.asof_day
      left join adjust ax on ax.id=d.id and ax.observation=c.d and (ax.clock='month')=c.monthly
      left join (select id,d,monthly,bool_or(urgent) urgent from market group by 1,2,3) m on m.id=d.id and m.d=c.d and m.monthly=c.monthly
      where not c.monthly or exists (select 1 from
      (select id,d from base where monthly union all select id,d from extra where monthly) a
      where a.id=d.id and a.d=c.d)""")
    totals=facts("""select outside0,monthly,count(*),count(ref),countif(rel='SAME_SESSION'),
      countif(rel='SAME_SESSION' and kind='NASDAQ_COMMON_HINT' and other_n=0),
      countif(rel='EARLIER_ONLY' and kind='NASDAQ_COMMON_HINT'),countif(early_n=0 and late_n>0),
      countif(disputed>0),countif(cross_n>0),countif(adjustment),countif(exchange_hint),countif(urgent)
      from audit group by 1,2 order by 1,2""")
    print('scope',totals,flush=True)
    check([t[2] for t in totals]==[7265747,346942,1155480,55361] and sum(t[10] for t in totals)==41669,'范围')
    check(facts("select count(*),count(distinct(id,d,monthly)),countif(eligible) from audit")==[[8823530,8823530,0]],'主键')
    return dict(scope=totals,states=facts("""select timing,count(*),countif(cross_cut),countif(prior_state='NOT_PAIRED')
      from signals group by 1 order by 1"""),anchor=facts("""select kind,count(*),countif(filings>1),countif(newly_paired>0)
       from points group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("申报交易线索","signals","id,dt,adsh,anchor"),("受理位置","points","ref"),("观察定位","audit","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'证券时段查证.lock'):run()
