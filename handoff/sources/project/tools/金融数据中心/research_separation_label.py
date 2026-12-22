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
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
from research_separation_axis import REPORT as AX,CAL,csv,gzip,sources
from research_unit_quotes import REPORT as UQ
from label_open_checks import REPORT as LABEL
from research_separation_audit import REPORT as AUD93,POST
DEST=OUT/'分离交易与观察端点'
REPORT=DEST/'端点核对.json'
POLICY=dict(BASE,目标='核对原标签日历与新证券类别风险的实际交集，区分进入、退出、期间和未入池的假设观察。',
 范围='全部原观察和1028个资格复核键，88个双价日、778个换码日、45个已限制窗口及旧复验集合。',
 输入='固定交易日历、独立报价、原始股类核查、证券资格、原标签端点与更名日。',
 判断规则='用交易日偏移+2进入，月末+22退出；日频退出未设。可比开盘需同口径且双源有值，价格相等不作确认。',
 容差='端点和键精确；开盘值按源值十进制比较，非同口径不做换算。',
 业务边界='候选日历不形成应入池结论。仅检查证据与日期，不生成收益、不改选股或行情。原报价和原标签保留。',
 输出='逐日比较、观察与风险日逐一关联、重点复核与旧键去重并集。',
 核验依据='原键、两版报价、双类别原日线、原始交易日顺序及核查回执。',
 独立验收='SQL定位后用独立日历和逐股日期索引逆向重建命中；单独保留从未入池的观察。')
def init(db):
    pins={}
    sources(db,pins,[(AX,'7c52f9819cc9819c039635806209ab6bb489b6d24443c6e4a7d0e921d0f45f3d',[('资格重查','review0')]),
        (UQ,'d2a2b9cfd65c78350fdfc65d9edbe64d282cc7a431d3e0b6d5f46876e774b9a4',[('股类标签复验','previous0')]),
        (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')]),
        (AUD93,'a69f02a80edd6b5bdc5c1c3e68446e650722c76462aa3922248286931922ae84',[('独立行情重查','dual0'),('更名双版','alias0'),('有值状态','valid0')]),
        (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',[('独立日线','kb'),('全段核查','px')])])
    pins[str(CAL)]=sha(CAL);check(pins[str(CAL)]=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14','日历')
    with gzip.open(CAL,'rt') as f:days=[x['session_date'] for x in csv.DictReader(f)]
    db.execute("""create temp table cal as select d,lead(d) over(order by d) decision,
        lead(d,2) over(order by d) first0,lead(d,22) over(order by d) last0 from (select unnest(?) d)""",[days])
    return pins

def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    check(facts("""select count(*),countif(monthly),countif(entry is distinct from first0
        or exit_day is distinct from if(monthly,last0,null) or eligible or first0 is null) from lab left join cal using(d)""")==[[7612689,346942,0]],'原交易端点')
    q("""create temp table pair0 as with raw as (select a.*,p.open::decimal(24,8) vendor_open,p.close split_close,
        s.o::decimal(24,8) share_open,u.o::decimal(24,8) unit_open,s.line0 share_ref,u.line0 unit_ref from dual0 a
        join px p on (a.id,a.dt,a.pos)=(p.id,p.dt,p.pos)
        join kb s on (a.share0,a.dt,p.share_line)=(s.sym,s.dt,s.line0)
        join kb u on (a.unit0,a.dt,p.unit_line)=(u.sym,u.dt,u.line0))
        select *,case when split_close is distinct from raw0 or least(share_open,unit_open,vendor_open)<=0
            or vendor_open is null or unit_open is null or share_open is null then 'UNRESOLVED'
            when vendor_open=share_open and vendor_open=unit_open then 'BOTH'
            when vendor_open=share_open then 'SHARE' when vendor_open=unit_open then 'UNIT' else 'NEITHER' end opens0 from raw""")
    check(facts('select count(*),count(distinct(id,dt)) from pair0')==[[88,88]],'双行情')
    q("""create temp table risk0 as select id::int id,dt,'DUAL' origin0,opens0 detail from pair0
        union all select id::int,dt,'RENAME',if(changed,'VOLUME_CHANGED','STABLE') from alias0
        union all select 171049,'2017-07-13','CHANGE','XELA_AFTER_CLOSE'""")
    q("""create temp table trial as select id::int id,d,purpose='MOM12_1' monthly,purpose from valid0 where input_state='F'""")
    q("""create temp table candidates as with absent0 as
        (select r.id,r.d,r.monthly,r.asof_day,c.first0 entry,if(r.monthly,c.last0,null) exit_day,false old_pool
        from review0 r join cal c using(d) where not old_selected),
        base0 as (select l.id,l.d,l.monthly,if(l.monthly,l.d,c.decision) asof_day,l.entry,l.exit_day,true old_pool
         from lab l join cal c using(d) where l.id in (select id from risk0) union all select * from absent0)
        select * from base0""")
    q("""create temp table hits as select a.*,r.dt,r.origin0,r.detail,r.dt=a.d at_obs,r.dt=a.asof_day at_decision,
        r.dt=a.entry at_open,coalesce(r.dt=a.exit_day,false) at_exit,coalesce(r.dt>a.entry and r.dt<a.exit_day,false) inside0,
        r.dt>a.d and r.dt<a.entry before_open,false eligible
        from candidates a join risk0 r on a.id=r.id and r.dt between a.d and coalesce(a.exit_day,a.entry)""")
    q("""create temp table queue0 as with touched as (
         select id,d,monthly,count(*) risk_days,bool_or(at_open or at_exit) endpoint,
         bool_or(origin0='DUAL' and (at_open or at_exit)) dual_endpoint,
         bool_or(origin0='DUAL' and (at_open or at_exit) and detail='UNIT') unit_endpoint
         from hits group by all),
        focus0 as (select id,d,monthly from touched union select id,d,monthly from previous0
           union select id,d,monthly from review0 union select id,d,monthly from trial)
        select f.*,if(f.monthly,f.d,c.decision) asof_day,c.first0 entry,if(f.monthly,c.last0,null) exit_day,
        l.id is not null old_pool,l.enter_state,l.exit_state,l.start_check,l.end_check,
        p.id is not null previous_key,r.class_basis,r.raw_state,r.reason0,t.purpose limited_trial,
        coalesce(h.risk_days,0) risks,coalesce(h.endpoint,false) endpoint,
        coalesce(h.dual_endpoint,false) dual_endpoint,coalesce(h.unit_endpoint,false) unit_endpoint,false eligible
        from focus0 f join cal c using(d) left join lab l using(id,d,monthly)
        left join previous0 p using(id,d,monthly) left join review0 r using(id,d,monthly)
        left join trial t using(id,d,monthly) left join touched h using(id,d,monthly)""")
    check(facts("""select count(*)=count(distinct(id,d,monthly)),countif(previous_key),countif(limited_trial is not null),
        countif(class_basis is not null),countif(not old_pool),countif(entry is null or (monthly and exit_day is null)
        or (raw_state is not null and (raw_state=1)<>old_pool)) from queue0""")==[[True,56665,45,1028,383,0]],'集合')
    check(facts("""select count(*) from queue0 a join previous0 p using(id,d,monthly)
        where not a.old_pool or (a.asof_day,a.entry,a.exit_day,a.enter_state,a.exit_state) is distinct from
        (p.asof_day,p.entry,p.exit_day,p.enter_state,p.exit_state)""")==[[0]],'旧时间')
    return dict(n=facts('select count(*),countif(old_pool),countif(old_pool and not previous_key),countif(monthly),countif(limited_trial is not null and not previous_key) from queue0'),
        opens=facts('select opens0,count(*),countif(ohlc_unit) from pair0 group by 1 order by 1'),
        touched=facts("""select origin0,old_pool,count(distinct(id,d,monthly)),count(distinct(id,dt)),countif(at_open),countif(at_exit),countif(inside0)
            from hits group by all order by 1,2"""),
        direct=facts('select old_pool,countif(dual_endpoint),countif(unit_endpoint),countif(endpoint) from queue0 group by 1 order by 1'),
        focus=facts('select class_basis,count(*),countif(previous_key),countif(endpoint) from queue0 where class_basis is not null group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('双开盘','pair0','id,dt'),('风险日','risk0','id,dt,origin0'),('日期交集','hits','id,d,monthly,dt,origin0'),('复验并集','queue0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
