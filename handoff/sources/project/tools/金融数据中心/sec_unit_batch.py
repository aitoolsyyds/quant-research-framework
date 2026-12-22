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

from research_unit_windows import REPORT as WIN
from research_unit_chain import REPORT as CHAIN
from sec_unit_history import REPORT as SLAC
from research_same_day import inputs
from sec_notes_reverse import receipt
from sec_notes_impact import receipt as clocks
from sec_notes_link import result
from sec_notes_partition import report
from research_panel import SRC
from collections import Counter
NAMES="2018q4 2019q2 2019q3 2019q4 2020q1 2020q2 2020q3 2020q4 2021q1 2021q2 2021q3 2021q4 2022q1 2022q2 2022q3 2022q4 2023q1 2023q2 2023q3 2023q4 2024q1 2024q2 2024q3 2024q4 2025_10 2025_11 2025_12 2025q1 2025q2 2025q3".split()
DEST=OUT/'证券范围反查'
REPORT=DEST/'全部申报与旧股类差集.json'

POLICY=dict(BASE,目标='从历史入围股反查实际证券类型，查明已有分拆事件和名称规则的漏报。按独立日期和季度证据区分单位、普通股和歧义。',
 范围='冻结三十包全部申报，合并去重与历史键反查。只将同一申报上下文内交易代码、主体、类别、交易所同时匹配且命中当日旧名单的记录作为类型证据定位。保留区间内正反标记。',
 输入='历史名单、全部股类事件和旧窗口限制、冻结的528批旧范围、四项输入复验并集、独立的季度证券对照及交易所申报。',
 判断规则='单位开头且带认股权证或权利的标题列为异常。不能将普通股作为组成部分或认股权证的标题直接认作单位。原本已有股类提示和本轮新增按准确日期与用途区分。',
 输出='历史证据区间、逐申报异常、逐个实际引用日及用途、季度线索、完整抽核清单、市场标记争议。只提供复验建议，不改资格及数值。',
 业务边界='同一代码在其他时间或其他公司不合并，未使用的字段不阻拦无关研究。申报归属不能证明连续上市或供应商可用。只按申报当日定位重查，期间不外推。季度单项线索不证明每日资格。',
 独立验收='原范围逐用途与旧复验和当日股类对照，保留未提示的证券和误报反例。按首末异常、冲突股类与正常对照冻结样本，后续单独回读原件。')
def init(db):
    pins=inputs(db)
    for f,k,v,h in [(receipt(NAMES),'反向全表','inv','808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'),
      (WIN,'证据区间','seg','d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed'),
      (WIN,'用途影响','usg','d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed'),
      (CHAIN,'季度类别定位','qt','50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75'),
      (clocks(NAMES),'月度传导','exposure','eaf6fde122e83730419d2e157f08f2a4c405e0777f1505fa81230b50cc38f161'),
      *[(SLAC,k,v,'6460c1b9fe98b29c9f76f522d1b43d5666d743e2c2dbddeb5b2b67b600fc51b6') for k,v in
       [('单位更正','unit_patch'),('实际依赖','additional'),('复验并集','requests')]]]:
        p=f.parent/(k+'.parquet')
        check(sha(f)==h and sha(p)==read(f)['files'][p.name],'前序')
        pins[str(f)]=h;pins[str(p)]=sha(p)
        db.read_parquet(str(p)).create_view(v)
    names=[]
    for n in NAMES:
        f=result(n);p=f.parent/'时钟.parquet'
        check(sha(f)==read(receipt(NAMES))['source'][str(f)] and sha(p)==read(f)['files'][p.name],'分区')
        pins[str(f)]=sha(f);pins[str(p)]=sha(p);names.append(str(p))
    db.read_parquet(names).create_view('clocks')
    f=SRC/'范围.json'
    check(sha(f)=='23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e','528批')
    pins[str(f)]=sha(f)
    items=read(f)['files']
    db.execute("create temp table keys0(id int,d varchar,cutoff_utc varchar,purpose varchar,formula_version varchar,source_id varchar)")
    for lane,purpose,source in [('fiscal','GP_AT','JKP153:gp_at'),('month56','MOM12_1','JKP153:ret_12_1'),('price77','NATR14','TALIB::NATR'),('price188','ROC10','TALIB::ROC')]:
        paths=[]
        for item in items.values():
            if item['lane']!=lane:continue
            p=item['scope']['path'];h=item['scope']['sha256']
            check(sha(Path(p))==h,'批次');paths.append(p);pins[p]=h
        check(len(paths)==132,'月')
        db.execute("""insert into keys0 select split_part(security_id,':',2)::int,observation_date,cutoff_utc,?,formula_version,source_id
             from read_parquet(?,hive_partitioning=false) where source_id=? and security_id in
             (select distinct 'SHARADAR:' || id::varchar from inv where id_state='MATCH' and (in_day or in_month) and
               regexp_matches(lower(trim(title0)),'^(new +|sub)?units?([:,. (]|$)') and regexp_matches(lower(title0),'warrant|right')
               union select 'SHARADAR:633592')""",[purpose,paths,source])
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(z) for z in q(sql).fetchall()]
    check(facts("select count(*),count(distinct adsh),countif(eligible) from clocks")==[[580057,580057,0]],'30包唯一')
    check(not q("select 1 from clocks full join inv using(adsh) where clocks.adsh is null or inv.adsh is null limit 1").fetchall(),'跨表')
    check(facts("select count(*),count(distinct adsh),countif(referenced),countif(visible0) from exposure where straddle")==[[4,3,0,0]],'时钟传播')
    check(facts("""select count(*),count(distinct (id,d,purpose)),countif(admission) from additional
      join keys0 using(id,d,cutoff_utc,purpose) join usg using(id,d,purpose,cutoff_utc,asof_day)""")==[[1526,1526,1526]],'用途覆盖')
    check(facts("""select count(*),count(distinct (id,d,purpose)) from keys0 where id=633592""")==[[612,612]],'同主体另一股')
    check(not q("""select 1 from unit_patch p where id<>634673 or corrected_in_scope or eligible or
      not exists(select 1 from seg s where s.id=p.id and s.sym=p.sym and s.lo<=p.asof_day and p.asof_day<s.hi and
       (s.product_hint='UNIT' or (s.side0='AFTER' and s.event_id=633592 and s.unit_quarters=6))) limit 1""").fetchall(),'股类旁证')
    q("""create temp table tagged as select i.*,s.status seg_status,s.product_hint,s.side0,s.unit_quarters,
      regexp_matches(lower(trim(title0)),'^(new +|sub)?units?([:,. (]|$)') unit0,
      regexp_matches(lower(title0),'warrant|right') component0
      from inv i left join seg s on i.id=s.id and i.sym0=s.sym and s.lo::date<=i.day0 and i.day0<s.hi::date
      where id_state='MATCH' and (in_day or in_month)""")
    q("""create temp table points as select * from tagged where unit0 and component0""")
    check(facts("select count(*),count(distinct (adsh,anchor)),count(distinct (id,day0)),count(distinct id) from points")==[[1183,1183,1110,94]],'申报')
    q("""create temp table spans as with g as (select id,company,sym0,lo,hi,min(day0) filter(unit0 and component0) first0,
      max(day0) filter(unit0 and component0) last0,countif(unit0 and component0) units,countif(not unit0) other0,
      countif(unit0 and component0 and seg_status is null and product_hint is null) unmarked,
      count(distinct day0) filter(unit0 and component0) dates0 from tagged group by all having units>0)
      select g.*,h.nq,case when id=634673 then 'CHECKED_SLACU' when other0>0 then 'MIXED'
        when dates0<2 then 'SINGLE_DATE' when nq>0 then 'QUARTER_SUPPORT' else 'NEEDS_SECOND_SOURCE' end review0,false eligible
      from g left join lateral(select count(distinct quarter_end) nq from qt where id=g.id and quarter_end::date between first0 and last0
       and status='SINGLE_HINT' and hint='UNIT' and not review and not removed and owners=1) h on true""")
    q("""create temp table quarterly as select a.company,a.sym0,a.lo,a.hi,b.* from spans a join qt b on a.id=b.id
         and b.quarter_end::date between a.first0 and a.last0""")
    q("""create temp table tasks as with dates as (
      select id,company,sym0,lo,hi,day0,list(distinct adsh order by adsh) refs0 from points group by all)
      select g.*,t.review0,p.d,p.asof_day,p.monthly,p.cutoff_utc,k.source_id,k.formula_version,k.purpose,
       u.admission,coalesce(u.admission,false) as already_in_class,a.stage0 prior_queue,
       case when g.id=634673 then 'SLACU_PATCH' when already_in_class then 'OLD_ADMISSION_REVIEW'
         when u.segments is not null then 'WINDOW_ONLY' else 'NEW_MARK' end as delta,false eligible
      from dates g join spans t using(id,company,sym0,lo,hi) join panel p on p.id=g.id and p.asof_day::date=g.day0
       join keys0 k on k.id=p.id and k.d=p.d and k.cutoff_utc=p.cutoff_utc and p.monthly=(k.purpose in ('MOM12_1','GP_AT'))
       left join usg u on u.id=k.id and u.d=k.d and u.purpose=k.purpose and u.cutoff_utc=k.cutoff_utc
       left join requests a on a.id=k.id and a.d=k.d and a.purpose=k.purpose""")
    check(not q("""select 1 from tasks group by id,day0,monthly having count(*)<>2 or count(distinct purpose)<>2 limit 1""").fetchall(),'用途重复')
    check(not q("""with a as (select distinct id,day0,in_day,in_month from points),b as
         (select id,day0,bool_or(not monthly) in_day,bool_or(monthly) in_month from tasks group by 1,2)
         select 1 from a full join b using(id,day0,in_day,in_month) where a.id is null or b.id is null limit 1""").fetchall(),'观察覆盖')
    q("""create temp table inspect as with t as (select a.*,s.review0,s.unmarked,
         if(a.component0 and a.unit0,'UNIT','ALTERNATIVE') sample0,
         row_number() over(partition by a.id,a.lo,a.hi,if(a.component0 and a.unit0,'UNIT','ALTERNATIVE') order by day0,adsh,anchor) rn,
         row_number() over(partition by a.id,a.lo,a.hi,if(a.component0 and a.unit0,'UNIT','ALTERNATIVE') order by day0 desc,adsh desc,anchor desc) rev
         from tagged a join spans s using(id,company,sym0,lo,hi) where s.unmarked>0)
         select * from t where rn=1 or (sample0='UNIT' and rev=1)""")
    q("""create temp table market as with hints as (
      select adsh,id,sym0,lower(title0) key_title,bool_or(venue0='NASDAQ') same_title from tagged group by all),
      cls as (select adsh,id,sym0,bool_or(venue0='NASDAQ' and kind0='COMMON_HINT') has_common from tagged group by all)
      select a.*,case when a.id=187108 then 'ENLC' when a.id=193197 then 'GM' when a.id=634673 then 'SLACU'
        when h.same_title then 'MULTIPLE' when c.has_common and regexp_matches(lower(a.title0),'notes due [0-9]{4}') then 'DEBT'
        else 'REVIEW' end route0 from tagged a join cls c using(adsh,id,sym0) join hints h
        on h.adsh=a.adsh and h.id=a.id and h.sym0=a.sym0 and h.key_title=lower(a.title0)
        where a.finding in ('MARKET_REVIEW','OTHER_MARKET')""")
    return dict(clocks=facts("select state0,count(*),countif(crossed),countif(near0) from clocks group by 1 order by 1"),
      unit=facts("select review0,count(*),countif(unmarked>0),sum(units),sum(unmarked) from spans group by 1 order by 1"),
      tasks=facts("select delta,count(*),count(distinct id),count(distinct (id,day0)),countif(prior_queue is not null) from tasks group by 1 order by 1"),
      market=facts("select route0,count(*),count(distinct id),countif(in_month) from market group by 1 order by 1"),
      sample=facts("select sample0,count(*),count(distinct id),count(distinct adsh) from inspect group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('股类原点','points','adsh,anchor'),('证据跨度','spans','id,lo,hi'),('季度提示','quarterly','id,lo,hi,quarter_end,slot,line_no'),('精确用途','tasks','id,d,purpose'),('核查样本','inspect','id,lo,day0,adsh,anchor'),('交易所冲突','market','adsh,anchor')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
