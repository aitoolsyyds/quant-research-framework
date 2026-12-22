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
from research_product_classes import REPORT as PRODUCT,UNION,END,LOOK,LBL,FIX,inputs,sources
from research_product_proof import REPORT as EVID
from research_span import STOCKS
from sec_class_prices import CAL,SRC,csv,gzip
DEST=OUT/'产品性质与观察修订'
REPORT=DEST/'历史资格非普通股更正层.json'
POLICY=dict(BASE,目标='在一致的申报与季度证据时间范围内分离非普通股，按原观察键核对涉及的真实输入和旧数值，保留未解决的全部分母。',
 范围='全池异常46个编号，另纳入旧股类风险独有的所有观察。直接用途和旧复验记录按键合并，历史资格候选单独保留。',
 输入='供应商主档、原始公司行动、历史区间、三十期申报标题、定宽季度原行、异常原件、日历和528个冻结批次。',
 判断规则='同一历史号和代码期间，至少两次确切同股类申报及两个不同季度唯一标识证据，无拆分或转股冲突。只取两类证据各自首末的交集，定位最近前后依据。冲突或证据不足不外推。',
 业务边界='本层是事后资格核对。时间范围外、不同主体、普通股与存托证券并列等不得直接排除。保留历史原值和未获时点证明的缺口。不计算、不引入标签作为特征。',
 输出='校核区间、逐日资格更正建议、直接用途回查、横截面影响、旧单侧风险核实、可回退并集。',
 独立验收='从冻结输入、资格、时钟和两类依据分别独立重建集合，核对没有重复和超范围；新旧原件和未调整键保持不变。')
def init(db):
    pins=inputs(db)
    sources(db,pins,[(PRODUCT,'b6275f8a39eec1c8cac237b449f5716a52402735f1dc8c6d7851730eeb1363b3',
          [('证据区间','g'),('季度类别','qt'),('观察复查','f'),('旧侧独有','prior_only')]),
       (EVID,'4d432a84bdeb6dddca3b61592a38490b33e0eeccfd15c47a24a31d1c86387604',[('上下文核证','e')]),
       (END,'e273b082a43e4039310febf5bb85eae0c8772bdd0d4550f18f32d4b94f16c06f',[('复验并集','priorq')]),
       (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','adj')])])
    def bind(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,'来源 '+p.name)
    bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as fd:ds=[r['session_date'] for r in csv.DictReader(fd)]
    db.execute("create temp table axis as select dt,lead(dt) over(order by dt) next_session from (select unnest(?) dt)",[ds])
    bind(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    parts=read(STOCKS)['files']
    files=[k for k in parts if re.search('year=202[0-5]/',k)]
    for k in files:bind(Path(k),parts[k])
    db.read_parquet(files,hive_partitioning=False).create_view('bars')
    binding=SRC/'范围.json';bind(binding,'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    parent=read(END)['source']
    for lane in ('price188','price77','month56','fiscal'):
        paths=[r['output']['path'] for r in read(binding)['files'].values() if r['lane']==lane]
        check(len(paths)==len(set(paths))==132,'分母')
        for k in paths:bind(Path(k),parent[k])
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table spans as with filings as (
        select id,sym,lo,hi,count(distinct adsh) nf,min(dt) a0,max(dt) a1,min(accepted) first_receipt,max(accepted) last_receipt,
         countif(id_state<>'MATCH' or venue0<>'NASDAQ' or inconsistent or independent_role<>if(g.ads_n>0,'ADS','UNIT')) bad
        from e join g using(id,sym,lo,hi) where route0 in ('UNIT_BOTH','ADS_BOTH') group by all),
       quarterly as (
        select g.id,g.sym,g.lo,g.hi,count(distinct q.period) filter(q.kind=if(g.ads_n>0,'ADS','UNIT')) nq,
         min(q.quarter_end) filter(q.kind=if(g.ads_n>0,'ADS','UNIT')) b0,max(q.quarter_end) filter(q.kind=if(g.ads_n>0,'ADS','UNIT')) b1
        from g join qt q using(id) where q.quarter_end>=g.lo and q.quarter_end<g.hi and q.status='SINGLE_HINT'
           and route0 in ('UNIT_BOTH','ADS_BOTH') group by all)
       select a.*,b.nq,b.b0,b.b1,g.route0,if(g.ads_n>0,'ADS','UNIT') role0,greatest(a.a0,b.b0) first0,least(a.a1,b.b1) last0
       from filings a join quarterly b using(id,sym,lo,hi) join g using(id,sym,lo,hi)""")
    check(facts("""select count(*),count(distinct id),sum(nf),sum(bad),countif(nq<2 or nf<2 or last0<first0 or first0<lo or last0>=hi)
       from spans""")==[[14,13,689,0,0]],'支持范围')
    check(not facts("""select s.id from spans s join qt q using(id) where q.quarter_end between first0 and last0 and q.status='SINGLE_HINT' and q.kind<>role0"""),'季度冲突')
    check(not facts("""select s.id from spans s join master m on s.id=m.permaticker join acts a on m.ticker=a.ticker
        and a.date between first0 and last0 where a.action not in ('dividend','split','namechangefrom','namechangeto')"""),'范围内主体事件')
    q("""create temp table patch as with slices as (
       select f.*,s.role0,s.first0,s.last0,x.next_session,v.volume raw_volume from f join spans s using(id,sym,lo,hi)
       join axis x on x.dt=f.asof_day left join bars v on v.ticker=f.ticker and v.date=f.asof_day
       where f.asof_day between s.first0 and s.last0),
       filed as (select a.id,a.sym,a.d,a.monthly,max(e.dt) filter(e.dt<=a.asof_day) prev_form,min(e.dt) filter(e.dt>=a.asof_day) next_form
       from slices a join e using(id,sym,lo,hi) group by all),
       quarterly as (select a.id,a.sym,a.d,a.monthly,max(q.quarter_end) filter(q.quarter_end<=a.asof_day) prev_q,
        min(q.quarter_end) filter(q.quarter_end>=a.asof_day) next_q
       from slices a join qt q on a.id=q.id and a.role0=q.kind and q.status='SINGLE_HINT' and q.quarter_end>=a.lo and q.quarter_end<a.hi group by all)
       select a.*,v.prev_form,v.next_form,b.prev_q,b.next_q,false proposed_common,false eligible
       from slices a join filed v using(id,sym,d,monthly) join quarterly b using(id,sym,d,monthly)""")
    check(facts("""select count(*)=count(distinct(id,d,monthly)),count(distinct id),countif(in_adj or eligible or proposed_common or
        raw_volume is null or next_session is null or prev_q is null or next_q is null or prev_form is null or next_form is null)
       from patch""")==[[True,13,0]],'更正范围')
    q("""create temp table adjusted as select * from adj union all by name select id,if(monthly,'month','day') as clock,
       d observation,asof_day decision,next_session,1 old_state,'ELIGIBLE_VENDOR_RECONSTRUCTION' old_reason,
       'NASDAQ' old_venue_hint,'NASDAQ' new_venue_hint,null market_candidate,if(role0='ADS','DEPOSITARY_NOT_COMMON','UNIT_NOT_COMMON') issue,
       'PRODUCT_PROOF_ONLY' restriction,null historical_vendor_known_at,false use_allowed from patch""")
    q("""create temp table inspect0 as with keys0 as (
       select id,d,monthly,'PRODUCT' tag from f union all select id,d,monthly,'PRIOR_ONLY' from prior_only),
       keys1 as (select id,d,monthly,bool_or(tag='PRODUCT') product0,bool_or(tag='PRIOR_ONLY') prev0 from keys0 group by all)
       select p.*,k.product0,k.prev0,a.role0,x.sym,x.lo,x.hi,
       case when a.id is not null then 'CORRECTION_LAYER' when c.id is not null then 'EARLIER_PATCH'
         when f.route0 like '%BOTH' then 'OUTSIDE_DUAL_DATES' else coalesce(f.route0,'SEPARATION') end route0,
       false eligible from keys1 k join panel p using(id,d,monthly)
       left join patch a using(id,d,monthly,asof_day) left join f using(id,d,monthly,asof_day)
       join intervals x on x.id=p.id and p.asof_day>=x.lo and p.asof_day<x.hi
       left join adj c on c.id=p.id and c.observation=p.d and c.clock=if(p.monthly,'month','day')""")
    check(facts('select count(*),count(distinct(id,d,monthly)),countif(prev0),countif(product0) from inspect0')==[[81819,81819,10362,79816]],'调查')
    q("""create temp table usage0 as with wanted as (
       select id,d,monthly,asof_day,cutoff_utc,sym,route0,role0,prev0,'SHARADAR:'||id sid,
       unnest(if(monthly,['MOM12_1','GP_AT'],['ROC10','NATR14'])) purpose,unnest([a_state,b_state]) old_state,
       unnest([a_change,b_change]) input_mask from inspect0),
       trial as (select security_id sid,observation_date d,cutoff_utc,'MOM12_1' purpose,modeled_return is not null valued,numerical_status flag from month56
       union all select security_id,observation_date,cutoff_utc,'ROC10',modeled_roc_pct is not null,numerical_status from price188
       union all select security_id,observation_date,cutoff_utc,'NATR14',modeled_natr_pct is not null,numerical_status from price77
       union all select security_id,observation_date,cutoff_utc,'GP_AT',modeled_ratio is not null,numerical_state from fiscal)
       select a.*,t.valued,t.flag,r.stage0 old_stage,false eligible from wanted a join trial t using(sid,d,cutoff_utc,purpose)
       left join priorq r using(id,d,asof_day,purpose)""")
    check(facts("select count(*),count(distinct(id,d,purpose)),countif(valued is distinct from (old_state=if(purpose='GP_AT','FINITE','PRESENT')) or (purpose='GP_AT' and flag is distinct from old_state)) from usage0")==[[163638,163638,0]],'试算引用')
    q("""create temp table recheck as select * from priorq union all
       select id,d,asof_day,purpose,input_mask,role0||'_NOT_COMMON','PRODUCT_DUAL'
       from usage0 where old_stage is null and route0='CORRECTION_LAYER'""")
    q("""create temp table affected as select p.d,p.monthly,p.asof_day,count(*) n0,countif(c.id is not null) affected_n,
       countif(c.id is null) remaining_n,false eligible from panel p join (select distinct d,monthly,asof_day from patch) t using(d,monthly,asof_day)
       left join patch c using(id,d,monthly,asof_day) group by all""")
    check(facts('select sum(affected_n),sum(n0-remaining_n) from affected')[0]==facts('select count(*),count(*) from patch')[0],'横截面')
    check(facts('select count(*)=count(distinct(id,d,purpose)) from recheck')==[[True]] and
        facts('select count(*)=count(distinct(id,clock,observation)),countif(use_allowed) from adjusted')==[[True,0]],'合并')
    return dict(confirmed=facts("select role0,count(*),countif(monthly),countif(raw_volume::double=0),countif(prev_form=next_form) from patch group by 1 order by 1"),
      rollup=facts("select route0,count(*),countif(prev0),countif(valued),countif(old_stage is null) from usage0 group by 1 order by 1"),
      impact=facts("select purpose,count(*),countif(valued),countif(old_stage is not null) from usage0 where route0='CORRECTION_LAYER' group by 1 order by 1"),
      totals=facts("select (select count(*) from adjusted),(select count(*) from recheck),(select count(*) from affected)"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('证据交集','spans','id,lo'),('分段更正','patch','id,d,monthly'),('资格调整并集','adjusted','id,clock,observation'),('旧观察对账','inspect0','id,d,monthly'),('实际用途','usage0','id,d,purpose'),('复验并集','recheck','id,d,purpose'),('横截面','affected','d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
