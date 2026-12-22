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
from sec_terminal_scope import REPORT as END,LBL,EDGE,LOOK,sources,LABEL,inputs,FIX
from sec_unit_label_dates import EARLIER
from sec_class_prices import REPORT as PRICE
DEST=OUT/'股类收益观察复验并集'
REPORT=DEST/'新旧原键及增量独立比对.json'
POLICY=dict(BASE,目标='按旧标签范围与本轮股类边界取并集，独立复核旧端点、末日号码与增量用途。保留只有一侧有提示的键。',
 范围='原37534个股类标签提示、决策到退出核查及末日追溯；无报价和缺行各列。只覆盖股类风险。',
 输入='冻结标签、旧提示、SEC证据、日期边界、各轮用途复验与整段调查。',
 判断规则='独立从原始标签键及行动的不同组合重建末日缺失；两版清单与原端点全等，未覆盖范围不消失。对前后程序切片的差异回读原分区。',
 输出='统一股类标签复验键、状态来源、新增用途复核以及边界回归用例。',
 业务边界='仅事后标签分支读取，禁止将此结果反馈为训练特征、当期排除或策略收益。未出现的应有行在另表保留。',
 独立验收='分侧反查集合、比对原时点，复验并集双向可逆，静默丢失必须为零。')
def init(db):
    pins=inputs(db)
    sources(db,pins,[(END,'e273b082a43e4039310febf5bb85eae0c8772bdd0d4550f18f32d4b94f16c06f',[('收益待核','lastq'),('复验并集','allq'),('实际输入','real0'),('原件核对','filing')]),
     (LBL,'fa9d3ec445b01319a52dc895e49f862c22f048f8bf1d44639e0b9c985f838285',[('末日观察','term'),('观察影响','hit'),('应有行待核','missing0')]),
     (LOOK,'3f9d04aa5cc4c6c8c2ee20c81b82d6e86977b39f4b43435355710544e371a763',[('复验结果','risk'),('原始输入','point0')]),
     (EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('关注原因','reason0')]),
     (PRICE,'d36d0fbb2fc84f40d98bea9fb391210d7ac6b865088904276f8dcf0ba256eba2',[('复验并集','prior0')]),
     (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')]),
     (EARLIER,'f80e75184ac7d6d924ec05993f20bf1e96266106ec2fca71b49e683ae246c893',[('收益观察股类风险','original0')])])
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table united as with src as (
       select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,'OLDER' tag from original0
       union all select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,reason from lastq),
       folded as (select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,
       bool_or(tag='OLDER') prev,bool_or(tag='PRIOR_DATE') date_range,bool_or(tag not in ('OLDER','PRIOR_DATE')) expansion,
       max(tag) filter(tag<>'OLDER') new_cause,count(*) source_n from src group by all)
       select f.*,l.start_identity,l.end_identity,l.start_check,l.end_check,
         l.first_line,l.last_line,t.old_sym terminal0,t.risk alias_risk,
         case when not f.prev then 'ADDED' when source_n=1 then 'PRESERVED' else 'BOTH' end origin,false eligible
       from folded f join lab l using(id,d,monthly,entry,enter_state)
       join panel p using(id,d,monthly,asof_day)
       left join term t using(id,d,monthly,asof_day)
       where f.exit_day is not distinct from l.exit_day and f.exit_state is not distinct from l.exit_state""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),sum(source_n),countif(prev),countif(date_range),countif(expansion),
       countif(terminal0 is not null),countif(eligible) from united""")==[[46237,46237,73409,37534,34246,1629,31,0]],'原键')
    for src,condition in [('original0','prev'),('lastq','date_range or expansion')]:
        a='select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state from '
        left=a+src;right=a+'united where '+condition
        check(facts(f'select count(*) from (({left} except all {right}) union all ({right} except all {left}))')==[[0]],'来源差分')
    q("""create temp table alias0 as with same_day as (
        select ticker,date,max(contraticker) filter(action='tickerchangefrom') from_sym,
         max(contraticker) filter(action='tickerchangeto') to_sym from acts where date>='2015' and date<'2026'
         group by ticker,date having countif(action='delisted')>0)
       select p.id,p.d,p.monthly,p.asof_day,a.from_sym,a.to_sym,l.entry,l.exit_day,l.enter_state,l.exit_state,m.hi,
       u.alias_risk,false eligible from same_day a join master m on a.ticker=m.ticker and m.price_role='stocks' and a.date between m.lo and m.hi
       join panel p on p.id=m.permaticker and p.asof_day=a.date join lab l on l.id=p.id and l.d=p.d and l.monthly=p.monthly
       left join united u on u.id=p.id and u.d=p.d and u.monthly=p.monthly and a.from_sym=u.terminal0
       where regexp_matches(a.to_sym,'[0-9]+$') and ends_with(a.from_sym,'U')""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(alias_risk is null or hi>=entry or
       enter_state is distinct from 1 or monthly and exit_state is distinct from 1),countif(monthly) from alias0""")==[[31,31,0,3]],'末日无报价')
    q("""create temp table delta0 as with newest as (
       select id,d,asof_day,purpose from allq except all select id,d,asof_day,purpose from prior0)
       select a.*,coalesce(r.valued,s.actual) had_value,false eligible from newest n join allq a using(id,d,asof_day,purpose)
       left join real0 r using(id,d,asof_day,purpose) left join risk s using(id,d,asof_day,purpose)""")
    check(facts('select count(*) from (from prior0 except all from allq)')==[[0]],'保留旧复验')
    check(facts("""select count(*),count(distinct(id,d,purpose)),countif(had_value is null),countif(had_value)
       from delta0""")==[[7279,7279,0,1608]],'已用')
    check(facts("""select count(*) from (select id,d,asof_day,purpose from real0 where terminal
       except all select id,d,asof_day,purpose from allq)""")==[[0]],'末日补齐')
    check(facts("select count(*),countif(in_prior or in_label or eligible) from missing0")==[[11,0]],'应查行')
    # Rebuild current quotes by actual input year, including previous-year tail.
    from research_span import STOCKS
    pins0=read(LOOK)['source'];check(sha(STOCKS)==pins0[str(STOCKS)],'行情目录')
    years=[r[0] for r in q("select distinct substr(dt,1,4) from point0").fetchall()]
    paths=sorted(p for p,h in read(STOCKS)['files'].items() if any('/year='+y+'/' in p for y in years) and h==pins0.get(p))
    check(all(sha(Path(p))==pins0[p] for p in paths),'行情文件')
    db.read_parquet(paths,hive_partitioning=False).create_view('curr0')
    q("""create temp table regression as select p.id,p.d,p.purpose,p.dt,p.pos,p.archive_px,p.current_code,
       if(p.purpose='MOM12_1',c.closeadj,c.close)::double actual_px,p.dt<'2021' early,false eligible
       from point0 p left join curr0 c on c.ticker=p.current_code and c.date=p.dt""")
    check(facts("""select count(*),countif(early),countif(actual_px is null or actual_px<>archive_px) from regression""")==[[9140,3,0]],'前期末日')
    return dict(by_source=facts("""select origin,monthly,count(*),countif(enter_state=1),countif(exit_state=1),count(terminal0) from united group by 1,2 order by 1,2"""),
      delta=facts("select stage0,count(*),countif(had_value) from delta0 group by 1 order by 1"),
      reference=facts("select min(dt),max(dt),count(*),countif(early) from regression"),
      terminal=facts("select count(*),count(distinct id),countif(monthly) from alias0"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('股类标签复验','united','id,d,monthly'),('末日核对','alias0','id,d,monthly'),('用途追加','delta0','id,d,purpose'),('真实日期回归','regression','id,d,purpose,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
