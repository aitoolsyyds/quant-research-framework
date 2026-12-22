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
from research_unit_siblings import REPORT as SIB
DIGEST='15e5ac3041c6d0bee8cd3bcbc20cfc90e9ee3eec4816e7d6caad618332dd73bb'
from research_sibling_raw import REPORT as RAW
RAW_HASH='29c9e9653e10da59aa8cf50a4adc73978cf1d83d7d728b24b4188d8b40b6eb50'
from research_class_dual import REPORT as DUAL
from research_pair_fields import REPORT as DETAIL
from research_class_overlay import REPORT as OVERLAY
from research_product_check import REPORT as URGENT
from research_unit_siblings import REPORT as SIB
old=SIB.parents[1].with_name('03307536ef51f839')/SIB.parent.name/SIB.name
def audits(db,pins):
    sources(db,pins,[
        (SIB,DIGEST,[('双编号行情','b')]),
        (old,'776b8314b04fa3b215c4b86884b9f4189866071d09429c0d0c5bb694a85ee87c',[('双编号行情','v0')]),
        (DUAL,'150e1afe53055a3a9a5e668e2f0c13d49d5b88c199f21d74cb7bef847780e7ee',[('配对范围','pairs'),('并存行情','days0')]),
        (DETAIL,'d31d6adec68b2db8f856c2a2f032766583b429ac06597924f0ffa24d08085225',[('配对','detail0'),('两侧价格','td')]),
        (OVERLAY,'f3b28eb8fc45a109b56cb315f00e4b29aff9e510980ce8e860de3f9017964a52',[('分离后旧行','overlay0')]),
        (URGENT,'9f863b9c7e2dbc6875241e0863f2e6993219bbe48ab0014953cbc8552cd5e33f',[('停牌删除与开盘','urgent')])])
    open_archive(db,'stocks',LATEST)
from key_clock_price_check import zero_status_gate
DEST=OUT/'双编号成交量精度'
REPORT=DEST/'原文字段与历史状态替代.json'
POLICY=dict(BASE,目标='消除拆分诊断中六位小数造成的假零并追查旧检查。保留旧证据并输出可回退差异。',
 范围='D003全表、双编号全期，旧配对418663日、844183侧、213个原端点和23个紧急观察。',
 输入='原串、独立ZIP原行、旧键和价格比较、旧风险与原始端点。旧检查只作对照。',
 判断规则='按原字符串有效数字判断零，十进制保留24位并以Python独立反查。旧比较只重验数值和判断受影响键，原代码和原池不变。',
 容差='原值十进制精确；不可表达或异常立即停止。旧显示值保留，非零不表示今日发生了足额成交。',
 核验依据='原文、原行号、未舍入十进制、对照旧原因和变化原因。',
 业务边界='仅旧股类诊断和交易状态补正。未核实独立报价不放行。来源变更须重新建立关联。',
 输出='全期精度变化、历史侧别及日状态覆盖层、原分区分母。',
 独立验收='SQL有效数字与原文十进制逐条核对，确认无受影响独立价格比较被静默复用。')
def init(db):
    pins={};audits(db,pins)
    sources(db,pins,[(RAW,RAW_HASH,[('双版位置','lineage')])])
    pins[str(STOCKS)]=sha(STOCKS)
    check(pins[str(STOCKS)]=='f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f','版本')
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    gate=zero_status_gate(db)
    q(f"""create temp table den as with a as (select distinct volume,count(*) n from base_archive group by volume),
       z as (select *,{gate} status0,volume::decimal(38,24) v from a)
       select status0,sum(n)::bigint n,sum(if(status0=1 and v::decimal(38,6)=0,n,0))::bigint false0,
       sum(if((status0=1 and v<=0) or (status0=2 and v<>0) or status0=3,n,0))::bigint mismatch from z group by 1""")
    check(facts('select sum(n),sum(mismatch) from den')==[[45761471,0]],'有效数字')
    check(facts("""select count(*),countif(a.v<>b.v::decimal(28,6) or a.uv is distinct from b.uv::decimal(28,6)),
       countif((a.uid,a.o,a.h,a.l,a.c,a.raw0,a.uo,a.uh,a.ul,a.uc,a.uraw) is distinct from
          (b.uid,b.o,b.h,b.l,b.c,b.raw0,b.uo,b.uh,b.ul,b.uc,b.uraw))
       from b join v0 a using(event_line,id,dt)""")==[[564430,0,0]],'旧版本')
    q("""create temp table delta as select b.id,b.event_line,b.dt,l.new_line,a.v old_volume,b.vtext original,b.v new_volume,
       b.uv unit_volume,a.class0 old_class,b.class0 new_class,a.v=0 and b.v>0 false_zero,false eligible
       from b join v0 a using(event_line,id,dt) join lineage l on l.ev=b.event_line and l.dt=b.dt and not l.unit0
       where (a.v,a.uv,a.class0) is distinct from (b.v,b.uv,b.class0)""")
    q("""create temp table prior as select t.*,a.volume as original,a.volume::decimal(38,24) as fixed
       from td t join detail0 d using(source_line) left join base_archive a on a.date=t.dt and a.ticker=if(t.side0='MAIN',d.ticker,d.unit_ticker)""")
    check(facts("""select count(*),countif(vol is distinct from fixed::decimal(26,6)),countif(vol<>fixed and
      (side0<>'MAIN' or dual_ref or not good or own_v is not null or alt_v is not null or not identity_ok)) from prior""")==[[844183,0,0]],'历史侧别')
    check(facts("""select count(*),countif((a.id,a.vol,a.uv,a.outcome) is distinct from (p.id,p.vol,u.vol,p.outcome))
       from days0 a join prior p using(source_line,dt) join prior u using(source_line,dt)
       where p.side0='MAIN' and u.side0='UNIT'""")==[[418663,0]],'双层')
    q("""create temp table corrections as with x as (
       select a.source_line,p.id,p.dt,p.side0,p.vol old_volume,p.original,p.fixed new_volume,u.fixed unit_volume,
         b.new_line,p.vol=0 and p.fixed>0 false_zero,p.basis old_basis,p.open_match prior_open,p.close_match prior_close,
         a.outcome prior_day,a.same_bar old_eq,a.same_ohlcv old_ohlcv,p.px=u.px and p.fixed=u.fixed new_eq,
         if(p.vol=0 and p.fixed>0,'REFERENCE_GAP',p.basis) new_basis,
         case when p.fixed<=0 or u.fixed<=0 then 'NO_TRADE_SIDE'
              when p.px=u.px and p.fixed=u.fixed then 'DUPLICATE' else 'OTHER' end new_day
       from days0 a join prior p using(source_line,dt) join prior u using(source_line,dt)
       join delta b on b.dt=p.dt and b.id=p.id
       where p.side0='MAIN' and u.side0='UNIT' and p.vol<>p.fixed)
       select *,case when not new_eq then false else old_ohlcv end new_ohlcv,if(false_zero,new_basis,prior_open) new_open,if(false_zero,new_basis,prior_close) new_close,false eligible from x""")
    check(facts("""select count(*),countif(false_zero),countif(new_line is null or (new_eq is distinct from old_eq and not(false_zero and unit_volume=0 and not new_eq))),
       countif(old_basis not in ('NO_TRADE','REFERENCE_GAP')) from corrections""")==[[1540,673,0,0]],'状态')
    check(facts("""select count(*),countif(vol<>fixed) from prior where vol<>fixed""")==[[1540,1540]],'来源差集')
    check(facts("""select count(*),countif(raw_volume::decimal(38,24)<>raw_volume::decimal(26,6)) from overlay0""")==[[213,0]],'旧端点')
    check(facts("""select count(*),countif(a.volume::decimal(38,24) is distinct from u.reported_volume)
       from urgent u left join base_archive a on a.ticker=u.ticker and a.date=u.asof_day""")==[[23,0]],'紧急')
    check(facts("select countif(a.new_volume<>b.new_volume),countif((a.prior_day<>a.new_day)<>(b.old_class<>b.new_class)) from corrections a join delta b using(id,dt)")==[[0,0]],'复核变更')
    for name in ['delta','corrections']:
        for t,w,v,z,n in q(f'select original,old_volume,new_volume,false_zero,new_line from {name}').fetchall():
            check(v==Decimal(t) and z==(w==0 and Decimal(t)>0) and n>=2,'原串')
    return dict(full=facts('from den order by 1'),all0=facts('select count(*),countif(false_zero),countif(old_class<>new_class) from delta'),
        earlier=facts("""select count(*),countif(false_zero),count(distinct id) filter(where false_zero),countif(prior_day<>new_day),
          countif(prior_open<>new_open),countif(prior_close<>new_close),countif(new_eq is distinct from old_eq),countif(new_ohlcv is distinct from old_ohlcv) from corrections"""),
        transitions=facts('select prior_day,new_day,count(*) from corrections group by 1,2 order by 1,2'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("旧诊断替代","corrections","source_line,dt"),("全期原量","delta","id,dt"),("有效数","den","status0")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
