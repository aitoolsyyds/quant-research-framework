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
from research_separation_audit import EV,POST,HISTORY,open_archive,OLDEST,LATEST,archives,STOCKS,BRANCH
from research_separation_axis import inputs,CAL,csv,gzip,sources
from research_separation_replay import REPORT as RR,OUTCOMES
from research_separation_events import SNAP
from research_separation_label import LABEL
from research_unit_siblings import REPORT as SIB
DIGEST='15e5ac3041c6d0bee8cd3bcbc20cfc90e9ee3eec4816e7d6caad618332dd73bb'
from research_sibling_raw import REPORT as RAW
RAW_HASH='29c9e9653e10da59aa8cf50a4adc73978cf1d83d7d728b24b4188d8b40b6eb50'
from research_sibling_volume import REPORT as VOL
VOL_HASH='5114063582043cf0a977672cc9169b6219e2d12ac678ea84b87751c4df596880'
from research_sibling_compare import REPORT as COMP
COMP_HASH='feaaddb75aaebe921ef2dff26128f29fcd7fc6a316e9fa2773ee4d01ddc3969c'
from research_pair_cnms import REPORT as PC,EXTRA
from research_pair_labels import REPORT as PL
from io import TextIOWrapper
DEST=OUT/'双编号历史变化归因'
REPORT=DEST/'版本变化与开盘引用.json'
POLICY=dict(BASE,目标='区分拆股尺度、证券更名、原始未复权价格修订与本地零量误判。仅核对受影响原观察。',
 范围='原491055个键中开盘或未复权收盘变化、原代码和分桶缺口。另核全部旧端点的六位小数误差。',
 输入='最新公司行动原始ZIP、旧快照还原、同期标准化及分层，旧诊断覆盖层，原报价线索。',
 判断规则='更名要求成对转入转出和两版准确键值。拆股按更新日和D007系数反推旧开盘，无法排除差异时保留。对原收盘改变且零量转正，按开盘单独标明是否变化。',
 业务边界='公司行动仅解释快照差异，不能用于此前的入池判定。收盘修订不自动说明进入价改变。未改原量、复权或价格。',
 容差='原未复权收盘精确，拆股旧开盘按最小记录单位0.001的半单位测试，不反推系数，不用汇总抵消逐行差异。',
 输出='事件原始行、两版逐键差异、受影响进入和退出、诊断纠正、去重复验键。',
 核验依据='旧归档回放与事件原行、未复权报价、独立价格比较、日历及实际使用端点。',
 独立验收='十进制和整数刻度分别复算，精确核对变更原因、旧日期、受影响原键和去重后全分母。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(COMP,COMP_HASH,[('双开盘分层','c0'),('旧输入对照','e0'),('风险并集','oldq')]),
        (SIB,DIGEST,[('双编号行情','b')]),(VOL,VOL_HASH,[('旧诊断替代','fix')]),
        (AUD94,'a69f02a80edd6b5bdc5c1c3e68446e650722c76462aa3922248286931922ae84',[('更名双版','prior_alias')])])
    for p,h in [(HISTORY/'stocks/清单.json','46a2fb1f64b5c76c6c5a9828d58b250c5e80c7bb4ef32e7425d751621fb16307'),
                (STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'),
                (SNAP,'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df')]:
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name)
    open_archive(db,'stocks',OLDEST)
    path=Path(read(SNAP)['actions']['path'])
    pins[str(path)]=sha(path);check(pins[str(path)]=='a8f0059843158ede88bacc38823d02f304ebfbc9a378c1be6ef41bb58b1f1a5a','行动')
    keys={x for x, in q("select distinct ticker from c0 where vintage not in ('ANCHORS_AGREE','RAW_CHANGE')").fetchall()}
    with ZipFile(path) as z,TextIOWrapper(z.open('actions.csv'),encoding='utf8',newline='') as f:
        events=[(n,r['ticker'],r['date'],r['action'],r['value'],r['contraticker']) for n,r in enumerate(csv.DictReader(f),2)
                if r['ticker'] in keys and r['action'] in ('split','tickerchangefrom','tickerchangeto','adrratiosplit')]
    q("""create temp table acts0 as select unnest(?) line0,unnest(?) ticker,unnest(?) dt,unnest(?) kind,unnest(?) val0,unnest(?) alt0""",[list(x) for x in zip(*events)])
    return pins
from research_separation_audit import REPORT as AUD94
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table changes as select c.id,c.dt,c.ticker,c.original,c.vintage,c.op,c.o,c.rawc,c.raw0,c.old_volume,c.v,c.so,c.sh,c.sl,c.sc,
       b.updated,a.line0,a.val0,abs(c.op-c.o*a.val0::decimal(16,9)) err0,
       coalesce(c.original,pa.share0) old_key,r.line0 from_line,t.line0 to_line,r.dt rename_day,
       x.open::decimal(30,10) old_o,x.closeunadj::decimal(30,10) old_c,x.volume old_text,
       c.o is distinct from old_o open_changed,c.raw0 is distinct from old_c close_changed,
       (c.o=c.so) ref_new,(old_o=c.so) ref_old,false eligible
       from c0 c join b using(id,dt)
       left join prior_alias pa on pa.id::int=c.id and pa.dt=c.dt
       left join archive_rows x on x.date=c.dt and x.ticker=coalesce(c.original,pa.share0)
       left join acts0 a on a.ticker=c.ticker and a.dt=b.updated and a.kind='split' and c.vintage='SCALE_CHANGE'
       left join acts0 r on r.ticker=c.ticker and r.dt>c.dt and r.kind='tickerchangefrom'
          and r.alt0=coalesce(c.original,pa.share0) and c.vintage in ('KEY','BUCKET_GAP')
       left join acts0 t on r.ticker=t.ticker and r.dt=t.dt and t.kind='tickerchangeto' and t.alt0=c.ticker
       where c.vintage<>'ANCHORS_AGREE'""")
    check(facts("""select count(*),count(distinct(id,dt)),countif(old_o is null or old_c is null),
       countif(vintage<>'BUCKET_GAP' and (op<>old_o or rawc<>old_c or old_volume<>old_text::double)),
       countif(vintage in ('BUCKET_GAP','KEY') and (from_line is null or to_line is null or open_changed or close_changed)),
       countif(vintage='SCALE_CHANGE' and (line0 is null or err0>0.0005 or close_changed or not open_changed or dt>=updated)),
       countif(vintage='RAW_CHANGE' and (old_volume<>0 or v<=0 or not close_changed)) from changes""")==[[4333,4333,0,0,0,0,0]],'类型核实')
    for a,b,c,d in q("select op,o,val0,err0 from changes where vintage='SCALE_CHANGE'").fetchall():
        old,new,ratio=a*1000,b*1000,Decimal(c)*10**9
        check(all(int(t)==t for t in [old,new,ratio]) and abs(int(old)*10**9-int(new)*int(ratio))==d*10**12,'整数刻度')
    q("""create temp table actual as select e.id,e.d,e.monthly,e.dt,e.role0,e.initial0,e.vintage,c.open_changed,c.close_changed,
       c.ref_new,c.ref_old,f.false_zero,f.new_basis,f.old_basis,f.new_day,f.prior_day,f.original,
       case when c.vintage='RAW_CHANGE' and c.open_changed then 'REVISED_OPEN'
            when c.vintage='RAW_CHANGE' then 'UNCHANGED_OPEN'
            when c.vintage='SCALE_CHANGE' then 'SPLIT_CONSISTENT'
            when c.vintage='KEY' then 'RENAMED'
            when c.vintage='BUCKET_GAP' then 'BUCKET_NOT_CAPTURED'
            else 'PRECISION_ONLY' end change0,false eligible from e0 e left join changes c using(id,dt)
       left join fix f using(id,dt) where c.id is not null or f.id is not null""")
    check(facts("""select countif(false_zero),countif(new_day<>prior_day),countif(false_zero and initial0<>0),
       countif(old_basis is not null),countif(eligible),count(*)=count(distinct(id,d,monthly,dt)) from actual""")==[[174,41,0,696,0,True]],'端点')
    q("""create temp table keys0 as with extra as (select id,d,monthly,bool_or(false_zero) false_zero,
        bool_or(open_changed) open_changed,bool_or(vintage='BUCKET_GAP') bucket_gap from actual group by 1,2,3)
        select coalesce(a.id,z.id) id,coalesce(a.d,z.d) d,coalesce(a.monthly,z.monthly) monthly,
        a.id is not null in_queue,coalesce(a.old_pool,true) old_pool,a.conflict0,a.open_hit,a.revision0,a.scale0,
        z.false_zero,z.open_changed,z.bucket_gap,false eligible from oldq a full join extra z using(id,d,monthly)""")
    check(facts('select count(*)=count(distinct(id,d,monthly)),countif(in_queue),countif(not old_pool),countif(conflict0) from keys0')==[[True,59672,383,26]],'复验')
    return dict(changes=facts('select vintage,count(*),countif(open_changed),countif(close_changed),countif(ref_new) from changes group by 1 order by 1'),
       ends=facts('select change0,count(*),countif(monthly),countif(initial0=0),countif(false_zero),countif(ref_new) from actual group by 1 order by 1'),
       merged=facts('select count(*),countif(not in_queue),countif(false_zero),countif(open_changed) from keys0'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("行动原行","acts0","line0"),("两版影响","changes","id,dt"),("实际端点","actual","id,d,monthly,dt"),("复验并集","keys0","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
