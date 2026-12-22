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
DEST=OUT/'双编号开盘影响'
REPORT=DEST/'普通股与单位证据分层.json'
POLICY=dict(BASE,目标='独立于收盘筛选，从开盘直接核对分离后历史观察。追踪新旧版本差异并保留正常对照。',
 范围='完整491055个日历键，双报价全量包含非命中。首五个有报价交易日为边界层，其他天为对照，不能据边界作更正。',
 输入='原包位置、双编号、独立日线、全量原端点、价格分桶、旧队列、公司行动。',
 判断规则='旧普通股开盘与独立单位开盘同值、异于独立普通股、来源同口径且正量为线索。另按独立普通股高低、独立单位整条日线和原包重合核实。',
 业务边界='对照不授予正确状态。价格相等、量额口径或收盘筛选单项均不足以改值。缺行业或到达证据不可发布。仅旧观察真实进入及退出端点，假设日期不算实际使用。',
 容差='旧二进制值经最短往返字符串与ZIP十进制原价校对。留存无可比、缺量、同值和不同值。拆股另核，不凭比值换算。',
 核验依据='双版本哈希、证券编号、原ZIP行、两侧独立行情、旧价格位置和事件键。',
 输出='逐日证据、跨版本价格变化、直接端点与风险并集，旧资格记录不动。',
 独立验收='从分离日历和原资格反向定位进入退出；边界样本结合独立原始行和交易报送复核。')
def init(db):
    pins={}
    sources(db,pins,[(SIB,DIGEST,[('双编号行情','b'),('原开盘回查','focus')]),
       (RAW,RAW_HASH,[('双版位置','lineage')]),(VOL,VOL_HASH,[('旧诊断替代','fix')]),
       (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',[('全段核查','px'),('独立日线','kb')]),
       (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')]),
       (OUTCOMES,'314622e68fe0fb935b30fc66e31a688627fad40c27d9b13a1acf723baa50d38b',[('复验并集','prior')])])
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table validref as with k as (
       select sym,dt,line0,o::varchar::decimal(34,14) op,h::varchar::decimal(34,14) hi,l::varchar::decimal(34,14) lo,
              c::varchar::decimal(34,14) cl,v::decimal(38,24) vol from kb)
       select *,lo>0 and lo<=least(op,cl) and hi>=greatest(op,cl) and vol>0 usable from k""")
    q("""create temp table compare0 as with x as (
       select b.id,b.uid,b.dt,b.event_line,b.ticker,b.uticker,b.start0,b.bar_no,b.class0,b.share0,b.unit0,
        p.original,p.pos,p.result0,p.early_change,p.open::varchar::decimal(34,14) op,p.close::varchar::decimal(34,14) cl,
        p.high::varchar::decimal(34,14) hi,p.low::varchar::decimal(34,14) lo,p.raw0::varchar::decimal(34,14) rawc,p.vol old_volume,
        b.o,b.raw0,b.v,b.uo,b.uraw,b.uv,b.same_vol,b.same_bar,b.same_open,b.same_close,
        m.old_line,m.new_line,m.diff0,u.old_line old_unit_line,u.new_line new_unit_line,
        s.line0 sr,s.op so,s.hi sh,s.lo sl,s.cl sc,s.vol sv,
        r.line0 ur,r.op ro,r.hi rh,r.lo rl,r.cl rc,r.vol rv,
        coalesce(s.usable,false) good_share,coalesce(r.usable,false) good_unit,
        m.prior_o,m.prior_c,m.prior_v from px p join b on p.event_line=b.event_line and p.dt=b.dt and p.id::int=b.id
        join lineage m on m.ev=b.event_line and m.dt=b.dt and not m.unit0
        left join lineage u on u.ev=b.event_line and u.dt=b.dt and u.unit0
        left join validref s on s.dt=p.dt and s.sym=p.share0 and s.line0=p.share_line
        left join validref r on r.dt=p.dt and r.sym=p.unit0 and r.line0=p.unit_line),
       y as (select *,case when pos is null then 'BUCKET_GAP' when old_line is null or original<>ticker then 'KEY'
            when op<>prior_o or rawc<>prior_c or prior_v::varchar::double<>old_volume then 'ORIGINAL_MISMATCH'
            when rawc<>raw0 then 'RAW_CHANGE' when op<>o then 'SCALE_CHANGE' else 'ANCHORS_AGREE' end vintage,
        case when early_change then 'IDENTITY' when pos is null then 'MISSING'
          when old_volume<=0 or old_volume is null then 'ZERO' when cl<>rawc or cl is null or rawc is null then 'SCALE'
          when not good_share or not good_unit then 'REFERENCE'
          when op=so and op=ro then 'BOTH' when op=ro then 'UNIT' when op=so then 'SHARE' else 'NEITHER' end open0,
        coalesce(good_share and old_volume>0 and cl=rawc and (op<sl or op>sh),false) outside0,
        coalesce(good_unit and cl=rawc and (op,hi,lo,cl)=(ro,rh,rl,rc),false) unit_bar,
        coalesce(good_share and cl=rawc and (op,hi,lo,cl)=(so,sh,sl,sc),false) share_bar,
        coalesce(good_share and good_unit and (rh<sl or sh<rl),false) separated,
        class0 in ('OHLCV','OHLC') and bar_no<=5 boundary0 from x)
       select *,case when open0='UNIT' and outside0 and class0 in ('OHLCV','OHLC') then 'CONFLICT'
          when open0='UNIT' then 'MATCH_ONLY' when boundary0 then 'EARLY_EQUAL'
          when class0='OHLCV' then 'EQUAL_VOLUME' when open0='SHARE' and share_bar then 'CONTROL'
          else 'OTHER' end priority0,false eligible from y""")
    check(facts("""select count(*),count(distinct(id,dt)),countif(sr is not null and ur is not null),countif(vintage='ORIGINAL_MISMATCH'),
        countif(vintage='BUCKET_GAP'),countif(open0='UNIT' and result0='UNIT') from compare0""")==[[491055,491055,8866,0,778,58]],'证据行')
    q("""create temp table ends0 as with d as (
       select id,d,monthly,entry dt,'ENTRY' role0,enter_state initial0,start_check cmp0 from lab
       union all select id,d,monthly,exit_day,'EXIT',exit_state,end_check from lab where monthly)
       select d.*,k.priority0,k.open0,k.vintage,k.class0,k.result0,k.outside0,k.unit_bar,k.separated,k.bar_no,
        p.id is not null previous0,p.unit_endpoint old_hit,false eligible
        from d join compare0 k using(id,dt) left join prior p using(id,d,monthly)""")
    check(facts("""select count(*)=count(distinct(id,d,monthly,role0)),countif(old_hit and open0='UNIT'),
       countif(old_hit and open0='UNIT' and role0='ENTRY'),countif(eligible) from ends0""")==[[True,24,24,0]],'旧端点')
    q("""create temp table keyed as with extra as (
       select id,d,monthly,count(*) n,bool_or(open0='UNIT') open_hit,bool_or(priority0='CONFLICT') conflict0,
         bool_or(vintage='RAW_CHANGE') revision0,bool_or(vintage='SCALE_CHANGE') scale0
         from ends0 where priority0 not in ('CONTROL','OTHER') or vintage in ('RAW_CHANGE','SCALE_CHANGE') group by 1,2,3)
       select coalesce(p.id,e.id) id,coalesce(p.d,e.d) d,coalesce(p.monthly,e.monthly) monthly,
          p.id is not null previous0,coalesce(p.old_pool,true) old_pool,e.n,e.open_hit,e.conflict0,e.revision0,e.scale0,
          false eligible from prior p full join extra e using(id,d,monthly)""")
    check(facts('select count(*)=count(distinct(id,d,monthly)),countif(previous0),countif(not old_pool) from keyed')==[[True,58087,383]],'队列')
    return dict(types=facts('select priority0,count(*),countif(result0=$$UNIT$$),countif(outside0) from compare0 group by 1 order by 1'),
       changed=facts('select vintage,count(*),count(distinct id) from compare0 group by 1 order by 1'),
       actual=facts("""select role0,priority0,count(*),countif(open0='UNIT'),countif(old_hit),countif(initial0=0),countif(unit_bar)
         from ends0 group by 1,2 order by 1,2"""),
       old=facts("""select count(*),countif(outside0),countif(unit_bar),countif(separated),countif(class0='OHLCV')
       from ends0 where old_hit and open0='UNIT'"""),
       queue=facts('select count(*),countif(not previous0),countif(open_hit),countif(conflict0),countif(revision0),countif(scale0) from keyed'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("双开盘分层","compare0","id,dt"),("旧输入对照","ends0","id,d,monthly,role0"),("风险并集","keyed","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
