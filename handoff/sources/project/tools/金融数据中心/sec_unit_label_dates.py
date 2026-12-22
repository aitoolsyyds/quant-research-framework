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
from sec_share_lookback import REPORT as LOOK,EDGE,sources,PRICE,CAL,gzip,csv
from sec_class_prices import FIX
from sec_class_ledger import raw,inputs
from research_pair_labels import LABEL,EARLIER
from collections import defaultdict
DEST=OUT/'单位交接与收益标签'
REPORT=DEST/'决策到退出独立核验.json'
POLICY=dict(BASE,目标='按完整交易日历复核组合单位、终止别名和起始交易日差异是否穿过收益观察。',
 范围='528个批次的全部观察，分别按日与月核对。108个分类区间、交易边界及同类退市末日。未决缺行另列。',
 输入='原始行动ZIP、冻结代码区间与交易日历、旧标签位置、候选资格、历史分类和复验台账。',
 判断规则='从决定日到最后观察日逐日查证，与区间交集独立比对。观察入场前、入场、持有中、退出分别记录。不按后见事件改变信号。',
 业务边界='只查观察时点和证券归属，不计算收益。单位拆分和终止的对价未获证明不当零。后缀或行业名称不能定性。',
 独立验收='D007原始双向改码和退市重建，逐日法与区间法对证，旧风险保留，零交集和不能定位的键单列。',
 输出='事件、来源、逐日角色、用途、旧提示差集及缺口。')
def init(db):
    pins=inputs(db)
    sources(db,pins,[(EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('股类交接','paired'),('同类末日','aliases'),('日期差集','gap'),('复验并集','queue0')]),
       (LOOK,'3f9d04aa5cc4c6c8c2ee20c81b82d6e86977b39f4b43435355710544e371a763',[('调查缺口','absent0'),('复验结果','traced')]),
       (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('范围规则','scope0'),('资格调整并集','adj')]),
       (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','labels')]),
       (EARLIER,'f80e75184ac7d6d924ec05993f20bf1e96266106ec2fca71b49e683ae246c893',[('收益观察股类风险','oldlab')])])
    check(sha(CAL)==read(EDGE)['source'][str(CAL)],'日期')
    pins[str(CAL)]=sha(CAL)
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f)]
    q=db.execute
    q("""create temp table axis as select dt,ix,lag(dt) over w prev,lead(dt) over w next0,lead(dt,2) over w enter0,
       lead(dt,22) over w exit0 from (select unnest(?) dt,unnest(?) ix) window w as (order by ix)""",[days,list(range(len(days)))])
    events=defaultdict(dict)
    for n,r in enumerate(raw('actions'),start=1):
        if r['action'] in ('tickerchangefrom','tickerchangeto','delisted') and '2015'<=r['date']<'2026':
            events[r['date'],r['ticker']][r['action']]=(r['contraticker'],n)
    source=[]
    for (dt,ticker),legs in sorted(events.items()):
        if len(legs)==3 and re.search('[0-9]$',legs['tickerchangeto'][0]):
            source.append((dt,ticker,*legs['tickerchangefrom'],*legs['tickerchangeto'],legs['delisted'][1]))
    q('create temp table ev(dt varchar,ticker varchar,old_sym varchar,from_line bigint,new_sym varchar,to_line bigint,last_line bigint)')
    db.executemany('insert into ev values (?,?,?,?,?,?,?)',source)
    check(q("""select count(*),countif(a.dt is null or e.dt is null) from ev e full join aliases a using(dt,ticker,old_sym,new_sym)""").fetchall()==[(677,0)],'原包')
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(l.id is null or p.id is null or a.dt is null or
       p.asof_day is distinct from if(p.monthly,p.d,a.next0) or l.entry is distinct from a.enter0 or
       l.exit_day is distinct from if(p.monthly,a.exit0,null) or l.eligible)
       from labels l full join panel p using(id,d,monthly) left join axis a on a.dt=p.d""").fetchall()==[(7612689,7612689,0)],'日历')
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table terminal as select e.*,a.id::int id,a.u_hint,a.verified_event,a.obs,a.monthly as month_obs,
       i.lo old_start,i.hi old_end,z.sym new_code,w.id is not null prior_day_unit,
       case when a.verified_event then 'DOCUMENTED_END' when w.id is not null then 'PRIOR_UNIT'
         when a.u_hint then 'SYMBOL_ONLY' else 'NUMERIC_CONTROL' end risk,false eligible
       from ev e join aliases a using(dt,ticker,old_sym,new_sym)
       join axis x using(dt)
       left join intervals i on i.id=a.id and i.sym=e.old_sym and i.hi=e.dt
       left join intervals z on z.id=a.id and z.lo=e.dt and z.sym=e.new_sym
       left join adj w on w.id=a.id and w.clock='day' and w.decision=x.prev and w.issue='UNIT_NOT_COMMON'
       where a.obs>0""")
    check(facts('select count(*),sum(obs),countif(old_start is null) from terminal')==[[196,220,0]],'事件匹配')
    q("""create temp table ranges0 as select id,sym0 sym,lo,hi,'UNIT' tag from scope0 where rule0<>'SHARE_CONFLICT'
       union all select id,old_sym,dt,(dt::date+1)::varchar,risk from terminal where risk<>'NUMERIC_CONTROL'
       union all select id,sym0,dt,(dt::date+1)::varchar,'DATE_CONFLICT' from gap where role0='SHARE'
       union all select alt::int,peer_symbol,dt,(dt::date+1)::varchar,'SUCCESSOR_CLOCK' from gap where role0='END'""")
    q("""create temp table span0 as select l.id,l.d,l.monthly,p.asof_day,l.entry,l.exit_day,l.enter_state,l.exit_state,
       l.start_check,l.end_check,l.start_identity,l.end_identity,x.ix,coalesce(l.exit_day,l.entry) last0,
       o.id is not null old_alert,o.admission old_admission from labels l join panel p using(id,d,monthly) join axis x on x.dt=l.d
       left join oldlab o using(id,d,monthly) where l.id in (select id from ranges0)""")
    q("""create temp table hit as select s.id,s.d,s.monthly,t.dt,b.sym,b.tag,b.lo,b.hi,
       case when t.dt=s.asof_day then 'ADMISSION' when t.dt=s.entry then 'ENTRY' when t.dt=s.exit_day then 'EXIT'
       when t.dt<s.entry then 'BEFORE_ENTRY' else 'INSIDE' end slot,false eligible
       from span0 s join axis t on t.ix between s.ix+if(s.monthly,0,1) and s.ix+if(s.monthly,22,2)
       join ranges0 b on s.id=b.id and t.dt>=b.lo and t.dt<b.hi""")
    check(facts("""with direct as (select s.id,s.d,s.monthly,b.tag,b.lo,b.hi,b.sym from span0 s join ranges0 b using(id)
       where greatest(b.lo,s.asof_day)<=least((b.hi::date-1)::varchar,s.last0) and exists
       (select * from axis a where a.dt between s.asof_day and s.last0 and a.dt>=b.lo and a.dt<b.hi)),
       grouped as (select distinct id,d,monthly,tag,lo,hi,sym from hit)
       select count(*) from ((from direct except all from grouped) union all (from grouped except all from direct))""")==[[0]],'区间')
    q("""create temp table impact as with summarized as (
       select id,d,monthly,bool_or(slot='ADMISSION') admission,bool_or(slot='BEFORE_ENTRY') before0,bool_or(slot='ENTRY') entry0,
       bool_or(slot='INSIDE') hold0,bool_or(slot='EXIT') exit0,bool_or(tag='UNIT') unit0,
       bool_or(tag in ('DOCUMENTED_END','PRIOR_UNIT','SYMBOL_ONLY')) end0,count(distinct dt) hit_days from hit group by all)
       select s.*,g.* exclude(id,d,monthly),false eligible from summarized g join span0 s using(id,d,monthly)""")
    check(facts("""select count(*)=count(distinct (id,d,monthly)),countif(not monthly and (exit0 or hold0 or before0) or eligible)
       from impact""")==[[True,0]],'角色')
    q("""create temp table omits as select a.*,x.enter0,if(a.monthly,x.exit0,null) exit0,p.id is not null in_prior,
       l.id is not null in_label from absent0 a join axis x on x.dt=a.d left join panel p using(id,d,monthly)
       left join labels l using(id,d,monthly)""")
    check(facts("select count(*),countif(in_prior or in_label or enter0 is null or monthly and exit0 is null) from omits")==[[11,0]],'应查范围')
    q("""create temp table tail0 as select t.id,t.dt,t.old_sym,t.risk,t.new_sym,p.d,p.monthly,p.asof_day,x.entry,x.exit_day,
       x.start_check,x.end_check,x.old_alert,x.enter_state,x.exit_state,p.a_state,p.b_state,
       a.id is not null prev_revised,q1.stage0 first_review,q2.stage0 second_review,false eligible
       from terminal t join panel p on p.id=t.id and p.asof_day=t.dt join impact x on x.id=p.id and x.d=p.d and x.monthly=p.monthly
       left join adj a on a.id=p.id and a.clock=if(p.monthly,'month','day') and a.observation=p.d
       left join queue0 q1 on q1.id=p.id and q1.d=p.d and q1.purpose=if(p.monthly,'MOM12_1','ROC10')
       left join queue0 q2 on q2.id=p.id and q2.d=p.d and q2.purpose=if(p.monthly,'GP_AT','NATR14')
       where t.u_hint""")
    check(facts("select count(*),count(distinct(id,d,monthly)),countif(old_alert),countif(prev_revised) from tail0")==[[31,31,0,0]],'末日')
    return dict(groups=facts("select risk,count(*),sum(obs),count(new_code) from terminal group by 1 order by 1"),
       counts=facts("""select monthly,count(*),countif(admission),countif(entry0),countif(hold0),countif(exit0),
        countif(before0),countif(not old_alert),countif(not admission),countif(unit0),countif(end0) from impact group by 1 order by 1"""),
       slots=facts("select tag,slot,count(distinct(id,d,monthly)) from hit group by 1,2 order by 1,2"),
       tails=facts("select risk,count(*),countif(first_review is null),countif(second_review is null),count(enter_state),count(exit_state) from tail0 group by 1 order by 1"),
       total=facts('select count(*) from hit')[0][0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('末日事件','terminal','dt,ticker'),('范围依据','ranges0','id,lo,tag'),('逐日关联','hit','id,d,monthly,dt,tag'),('观察影响','impact','id,d,monthly'),('应有行待核','omits','id,d,monthly'),('末日观察','tail0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
