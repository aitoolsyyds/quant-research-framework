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
DEST=OUT/'拆分后证券双编号'
REPORT=DEST/'全期双编号配对.json'
POLICY=dict(BASE,目标='检查同一供应商是否给普通股和仍在交易的组合单位保留了相同报价，并从开盘直接定位风险。',
 范围='全部1422条分离事件，限定在对应证券历史段内。对每对可定位证券保留任一侧有报价的日期，不要求有独立报价。',
 输入='证券主档、双向关联、上市及分离事件、标准股票行情、历史交易日及独立双价、原标签。',
 判断规则='按同一申报主体、不同永久编号、独立上市原代码和双向关联建候选对。按事件行和日期匹配。无位移依据不推算开盘，保留缺价、迟建档和代码冲突。',
 容差='日期、原始收盘及开高低收等值比较，成交量原串保留，用24位小数复核，六位小数会造成假零，旧摘要03307536ef51f839只留作失败对照。保留不同复权、不同成交口径及代码重复使用。',
 核验依据='原始版本D003、D007、主档，第三方原始日线。相同供应商两条行情不能视为独立核实。',
 业务边界='相同行情只能触发复核，非改价依据。资格和标签分开，不把事后形成的关系用作当时的股票池。',
 输出='全部关系候选、分离事件覆盖、逐键双报价比较和异常分类。',
 独立验收='独立从原始ZIP核查同日价格、缺失及主键，并与旧版和独立日线交叉检查。')
def init(db):
    pins=inputs(db)
    sources(db,pins,[(EV,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',[('全期拆分','events0')]),
       (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',[('全段核查','px'),('独立日线','kb')]),
       (RR,'3a4a8cc7d2aaa9c51599ca01ef12c7f0a00b1782dc1f1b916dbfbcb19dc871c8',[('原观察定位','oldfocus')])])
    for p,h in [(HISTORY/'stocks/清单.json','46a2fb1f64b5c76c6c5a9828d58b250c5e80c7bb4ef32e7425d751621fb16307'),
                 (STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')]:
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name)
    check(set(archives('stocks'))=={OLDEST,LATEST} and read(HISTORY/'stocks/清单.json')['current']==LATEST,'版本')
    open_archive(db,'stocks',LATEST)
    return pins

def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table options0 as select e.event_line,e.id::int id,e.ticker,e.start0,e.unit0,e.cik,
        z.date::varchar relation_day,z.contraticker uticker,m.permaticker::int uid,m.cik ucik,m.first_symbol,m.lo::varchar listed,m.hi::varchar final0,
        a.date::varchar listed0,x.date::varchar reverse_day,case
          when m.cik is distinct from e.cik or e.cik is null then 'ISSUER'
          when m.first_symbol is distinct from e.unit0 then 'ORIGINAL_SYMBOL'
          when a.ticker is null or x.ticker is null or m.price_role<>'stocks' or e.id=m.permaticker then 'LINK'
          when m.lo::varchar=e.start0 then 'SAME_DAY' when m.lo::varchar>e.start0 then 'LATER' else 'EARLIER' end status0
        from events0 e join acts z on z.action='relation' and z.ticker=e.ticker
        left join master m on m.ticker=z.contraticker
        left join acts x on x.action='relation' and x.ticker=m.ticker and x.contraticker=e.ticker
        left join acts a on a.action='listed' and a.ticker=m.ticker and a.contraticker=e.unit0 and a.date=m.lo""")
    q("""create temp table mapping as select e.event_line,e.id::int id,e.ticker,e.unit0,e.share0,e.cik,e.venue,e.start0,e.hi,
        e.early_change,e.names0,e.from_line,e.to_line,o.uid,o.uticker,o.listed,o.final0,o.relation_day,o.reverse_day,
        coalesce(o.status0,'UNRESOLVED') status0,false eligible from events0 e left join options0 o on
        e.event_line=o.event_line and o.status0 in ('SAME_DAY','LATER')""")
    check(facts('select count(*),count(distinct event_line),count(uid),count(distinct uid),countif(status0=$$SAME_DAY$$) from mapping')==[[1422,1422,1229,1229,1194]],'双编号')
    q("""create temp table vendor as select ticker,date::varchar dt,open::decimal(28,10) o,high::decimal(28,10) h,low::decimal(28,10) l,
        close::decimal(28,10) c,volume vtext,volume::decimal(38,24) v,closeunadj::decimal(28,10) raw0,lastupdated::varchar as updated
        from base_archive where ticker in (select ticker from mapping union select uticker from mapping)
        and date>=(select min(start0) from mapping)""")
    check(not q("""select 1 from vendor where (vtext::double>0)<>(v>0) or v::double<>vtext::double and abs(v::double-vtext::double)>1e-14*abs(vtext::double) limit 1""").fetchall(),'量级')
    q("""create temp table dual as with a as (
          select m.event_line,p.* from mapping m join vendor p on p.ticker=m.ticker and p.dt>=m.start0 and p.dt<m.hi),
        b as (select m.event_line,p.* from mapping m join vendor p on p.ticker=m.uticker and p.dt>=m.start0 and p.dt<m.hi),
        z as (select coalesce(a.event_line,b.event_line) event_line,coalesce(a.dt,b.dt) dt,a.o,a.h,a.l,a.c,a.v,a.vtext,a.raw0,a.updated,
             b.o uo,b.h uh,b.l ul,b.c uc,b.v uv,b.vtext uvtext,b.raw0 uraw,b.updated uupdated
             from a full join b using(event_line,dt))
        select m.event_line,m.id,m.uid,m.ticker,m.uticker,m.share0,m.unit0,m.start0,m.hi,z.* exclude(event_line),
            row_number() over(partition by m.event_line order by z.dt) bar_no,
            z.dt between m.listed and m.final0 unit_span,
            z.c=z.raw0 and z.uc=z.uraw unscaled,z.raw0=z.uraw same_close,z.o=z.uo same_open,
            z.o=z.uo and z.h=z.uh and z.l=z.ul and z.c=z.uc same_bar,z.v=z.uv same_vol,
            case when m.uid is null then 'NO_LINK' when m.early_change or m.to_line is null or z.dt<m.listed or z.dt>m.final0 then 'IDENTITY'
              when z.o is null then 'NO_PRIMARY' when z.uo is null then 'NO_UNIT'
              when least(z.v,z.uv)<=0 or z.v is null or z.uv is null then 'VOLUME'
              when not unscaled or unscaled is null then 'SCALE'
              when same_bar and same_vol then 'OHLCV' when same_bar then 'OHLC'
              when same_open and same_close then 'OC' when same_open then 'OPEN' when same_close then 'CLOSE' else 'DIFFERENT' end class0,
              false eligible from z join mapping m using(event_line)""")
    check(facts("""select count(*)=count(distinct(id,dt)),countif(dt<start0 or dt>=hi),countif(uid=id),countif(eligible),
      countif(uid is not null and uo is not null and not unit_span) from dual""")==[[True,0,0,0,0]],'报价范围')
    q("""create temp table original0 as select a.*,b.uid,b.bar_no,b.class0,b.same_open,b.same_close,b.same_bar,b.same_vol,
           b.o,b.uo,b.raw0,b.uraw,b.v,b.uv,b.updated,b.uupdated from oldfocus a left join dual b using(id,dt)""")
    check(facts("""select count(*),countif(old_pool and opens0='UNIT'),countif(old_pool and opens0='UNIT' and same_open and same_close),
        count(distinct(id,dt)) filter(where old_pool and opens0='UNIT') from original0""")==[[46,24,24,22]],'原24个观察')
    return dict(precision=facts("select countif(v<>v::decimal(28,6)),countif(v>0 and v::decimal(28,6)=0),countif(uv<>uv::decimal(28,6)),countif(uv>0 and uv::decimal(28,6)=0) from dual"),links=facts('select status0,count(*) from mapping group by 1 order by 1'),
        all0=facts('select count(*),count(distinct event_line),count(uid),count(o),count(uo) from dual'),
        states=facts("select class0,count(*),count(distinct id),countif(bar_no<=5) from dual group by 1 order by 1"),
        prior=facts("select class0,count(*),count(distinct(id,dt)),max(bar_no) from original0 where old_pool and opens0='UNIT' group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("关系候选","options0","event_line,uticker"),("永久编号","mapping","event_line"),("双编号行情","dual","id,dt"),("原开盘回查","original0","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
