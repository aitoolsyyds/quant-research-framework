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
from research_separation_audit import EV,POST,HISTORY,open_archive,OLDEST,LATEST,archives,STOCKS,BRANCH
from research_separation_axis import inputs,CAL,csv,gzip,sources
from research_separation_replay import REPORT as RR,OUTCOMES
from research_separation_events import SNAP
from research_separation_label import LABEL
from research_input_dependencies import panel,REPORT as DEP
from research_gp_exposure_check import SCOPE
from research_unknown_axis import REPORT as UNKNOWN
from sec_label_union import FIX
from window_exceptions import REPORT as EX
from research_panel import MASTER,STOCKS
from label_open_checks import REPORT as LAB
DEST=OUT/'五用途旧池覆盖'
REPORT=DEST/'历史输入与缺口复核.json'
DOCS=[(DEP,'a66318f1daa8a2a25e8003bd2ae3473fcdf3d223f884b2e1a6d0ba39d76f4171',[('复验并集','iq')]),
 (SCOPE,'511f9abe7e8640d7e9b431a143c8bdbe16e552496f4729a2c50df977d9963d14',[('全观察限制','gp')]),
 (UNKNOWN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('未知状态','uk')]),
 (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','ax')]),
 (LAB,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')])]
LANES={'price188':'ROC10','price77':'NATR14','month56':'MOM12_1','fiscal':'GP_AT'}
POLICY=dict(BASE,目标='逐键复核旧输入和应复验观察。查清新版有行情而旧输入缺失的实际日期，减少无关追查。',
 范围='四条历史输入、独立标签日程、池外未知和增补资格，2015至2025。旧股票池不充当完整历史。',
 输入='原输入状态，旧日月观察，独立开盘校核，财报交叠，双版行情，新版股票主档及拆分与上市证据。',
 业务边界='不计算或填充收益及指标。事后身份和日程不能用于交易日预测。月末十二个位置都纳入，日频退出未定义。',
 判断规则='先核每种时钟的完整键、截止与原状态。记录价格有值、覆盖、资格、成交量和疑点。双版价变仅对应目的字段触发，复用历史队列。',
 容差='键及日历精确一致，复权和旧代码不可替代。缺行保留，按日期去重。',
 输出='分年分用途覆盖与资格，池外未知，输入缺口及原始观察对应关系，复验队列增量分解。',
 核验依据='交易日历、原件、月度批次、资格矩阵、按用途冻结范围、旧面板。',
 独立验收='双向查孤键和重复、逐键对照首个缺口，检查独立时钟及未入池键；汇总不得掩盖缺行。')
def init(db):
    pins={}
    panel(db,pins);sources(db,pins,DOCS)
    def pin(p,h):
        check(sha(p)==h,p.name);pins[str(p)]=h;return p
    z=read(pin(EX,'1f6640f893d16aa2955a49b54f518ba69d99b2939ada455d2397e2f3ba39ef18'))
    for item in z['aliases'].values():
        e=item['evidence'];pin(Path(e['path']),e['sha256'])
    db.read_parquet(str(pin(MASTER,'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db'))).create_view('sm')
    hist=read(pin(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'))
    db.read_parquet([str(pin(Path(k),v)) for k,v in hist['files'].items() if any('year='+y+'/' in k for y in ('2024','2025'))],
         hive_partitioning=False).create_view('px')
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(x) for x in q(sql).fetchall()]
    def empty(sql):check(not q(sql+' limit 1').fetchall(),sql[:90])
    q("""create temp table keys0 as select id,clock='month' monthly,observation d,decision,old_state from ax""")
    empty("select id,d,monthly from keys0 group by all having count(*)<>1")
    empty("select * from uk join base using(id,d,monthly)")
    empty("""select * from keys0 k left join base b using(id,d,monthly) where (b.id is not null)<>coalesce(old_state=1,false)
       or (b.id is not null and decision<>b.asof_day)""")
    empty("select * from base where known_from is not null")
    empty("select * from iq where not in_old and (price_any or gap0 or volume_revision or purpose='GP_AT')")
    empty("select * from iq i anti join base b on b.id=i.id and b.d=i.d and b.asof_day=i.asof_day and b.monthly=(i.purpose in ('GP_AT','MOM12_1'))")
    empty("select * from gp where eligible")
    q("""create temp table outside0 as select id,d,monthly,coalesce(u.asof_day,k.decision) asof_day,
       u.why,k.id is not null adjust0,false eligible from uk u full join
       (select * from keys0 where old_state is distinct from 1) k using(id,d,monthly)""")
    empty("select id,d,monthly from outside0 group by all having count(*)<>1")
    q("""create temp table summary(y varchar,purpose varchar,monthly boolean,n bigint,usable_number bigint,
      held_clock bigint,changed_membership bigint,prior_queue bigint,price_review bigint,volume_only_added bigint,
      unrelated_added bigint,eligible boolean)""")
    for lane,purpose in LANES.items():
        monthly=lane in ('month56','fiscal')
        st='numerical_state' if lane=='fiscal' else 'numerical_status'
        q(f"""create or replace temp table raw0 as select split_part(security_id,':',2)::int id,
          observation_date d,cutoff_utc,{st} st,release_state from {lane}""")
        empty("select id,d from raw0 group by all having count(*)<>1")
        empty(f"""select * from raw0 a full join (select * from base where monthly={monthly}) b using(id,d,cutoff_utc)
          where a.id is null or b.id is null or release_state is distinct from 'HELD_CLOCK'""")
        if lane=='fiscal':
            empty("""select * from raw0 r full join (select split_part(security_id,':',2)::int id,d,phase,cutoff from gp) g using(id,d)
              where r.id is null or g.id is null or r.cutoff_utc::timestamptz is distinct from g.cutoff
              or r.st<>if(g.phase='ANCHOR','HELD',g.phase)""")
        q(f"""insert into summary select left(r.d,4),'{purpose}',{monthly},count(*),countif(r.st in ('VALID','FINITE')),
         countif(r.release_state='HELD_CLOCK'),count(k.id),countif(i.in_old),countif(i.price_any or i.gap0),
         countif(not i.in_old and i.volume_precision),countif(not i.in_old and not i.volume_precision),false
         from raw0 r left join keys0 k on k.id=r.id and k.d=r.d and k.monthly={monthly}
         left join iq i on i.id=r.id and i.d=r.d and i.purpose='{purpose}' group by 1""")
        print(lane,facts("select count(*) from raw0"),flush=True)
    empty("""select * from lab l full join base b using(id,d,monthly)
        where l.id is null or b.id is null or l.eligible or entry<=asof_day or monthly<>(exit_day is not null)""")
    q("""insert into summary select left(l.d,4),'RETURN_LABELS',monthly,count(*),null,null,count(k.id),null,null,null,null,false
        from lab l left join keys0 k using(id,d,monthly) group by 1,3""")
    q("""create temp table missing as with lost as (
        select id,d,'ROC10' purpose,unnest([lag_day,d]) dt,unnest([lag_source_row_id,current_source_row_id]) ref0
        from price188 join base on security_id='SHARADAR:'||id and d=observation_date and not monthly
        where a_state='PRESENT' and numerical_status<>'VALID'
        union all select id,d,'MOM12_1',unnest(dates0),unnest(source_row_ids)
        from month56 join base on security_id='SHARADAR:'||id and d=observation_date and monthly
        join months m on m.dt=d where a_state='PRESENT' and numerical_status<>'VALID')
        select l.id,l.d,purpose,l.dt,s.ticker,p.date is not null has_now,
        case when l.id=645208 and l.dt='2025-09-11' then 'FIRST_SESSION'
             when l.id=641563 then if(l.dt<'2024-05-13','BEFORE_SEPARATION','ALIAS_REVIEW')
             when l.id=641950 then if(l.dt<'2024-07-17','BEFORE_SEPARATION','ALIAS_REVIEW')
             else 'UNRESOLVED' end issue,false eligible from lost l join sm s on s.permaticker::int=l.id
        left join px p on p.ticker=s.ticker and p.date=l.dt where l.ref0 is null""")
    gap=facts("""select id,purpose,issue,count(*),count(distinct d),count(distinct dt),countif(has_now)
       from missing group by 1,2,3 order by 1,2,3""")
    total=facts("""select purpose,sum(n)::bigint,sum(usable_number)::bigint,sum(held_clock)::bigint,sum(changed_membership)::bigint,
       sum(prior_queue)::bigint,sum(price_review)::bigint,sum(volume_only_added)::bigint,sum(unrelated_added)::bigint
       from summary group by 1 order by 1""")
    print(total,gap,flush=True)
    check(sum(t[1] for t in total)==22838067 and sum(t[2] or 0 for t in total)==12971926,'合计')
    check(facts("""select count(distinct(id,d,purpose)),countif(not has_now),countif(issue='UNRESOLVED')
      from missing""")==[[798,0,0]],'缺口')
    return dict(totals=total,missing=gap,outside=facts("""select monthly,count(*),count(why),countif(adjust0)
      from outside0 group by 1 order by 1"""),label_only=facts("""select monthly,count(*),countif(enter_state=0),
        countif(enter_state=0 and exit_state=0),countif(exit_day is null) from lab group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("按年用途","summary","purpose,monthly,y"),("旧缺口","missing","id,d,purpose,dt"),("池外待核","outside0","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
