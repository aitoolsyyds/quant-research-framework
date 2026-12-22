"""Keep changes to future observation windows in the dedicated, post-decision tree."""
from research_pair_impact import REPORT as IMP,RAW,prepare,CAL,gzip,csv
from research_unit_audit import LABEL,REPORT as EARLIER
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'分离后标签核查'
REPORT=DEST/'交易日与开盘复核.json'
POLICY=dict(BASE,目标='查分离前后证券问题如何影响后续观察的实际开盘、区间和决策日，不将事后信息送回选股。',
 输入='原观察、独立端点、日历和两侧原行核验。原资格时刻只读，旧标签风险范围另计。',
 范围='所有原观察与开盘端点。配对证据覆盖至2026年2月3日，每个位置独立核对。日频没有约定退出日。',
 判断规则='以观察后第2个交易日进入，月末第22个交易日退出。判定日、进入前、开盘、区间内、退出日分别计数。独立开盘只看对应代码和同日字段；同价值不证明身份。优先追查整根日线指向交易区间不交的另一种证券。',
 业务边界='不读收益值，不用于筛选训练样本。开盘未调依据不足时不比较。配对范围以外和无第三方资料不按通过。',
 输出='独立观察日和角色、开盘比对结果、重点观察与旧标签范围差异。只保留事后分区。',
 独立验收='日历双向逐键验证，区分月末及日频，检查跨年、已退市、无开盘和对方证券。核原始持有区间起止与新旧范围。',
 完成条件='观察键不丢失。所有交集可按交易日、证据行、进入与退出时刻回查。禁止自动授予研究资格。')
def init(db):
    q=db.execute;pins=prepare(db)
    for ref,h,t,name in [
       (RAW,'cf7446dfe34acd643de4dbc0c5790d9e2b450f6aa6a0455e2a5f674139354eec','daily','日线独立复核'),
       (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107','labels','端点核查'),
       (EARLIER,'f80e75184ac7d6d924ec05993f20bf1e96266106ec2fca71b49e683ae246c893','oldlab','收益观察股类风险'),
       (IMP,'703e93894374cf561705594ddb8b43565358e6fcfc85a31c82901ae4a30aaef1','events0','重点交易日')]:
        path=ref.parent/(name+'.parquet');pins[str(ref)]=h;pins[str(path)]=read(ref)['files'][path.name]
        db.read_parquet(str(path)).create_view(t)
    check(all(sha(Path(k))==h for k,h in pins.items()),'证据')
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date']<='2026-02-03']
    q('create temp table axis as select unnest(?) dt,unnest(?) ix',[days,list(range(len(days)))])
    q("""create temp table times as select dt,ix,lead(dt) over w next_day,lead(dt,2) over w enter_day,
       lead(dt,22) over w finish from axis window w as (order by ix)""")
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(p.id is null or l.id is null or t.dt is null or l.eligible
         or p.asof_day is distinct from if(p.monthly,t.dt,t.next_day) or l.entry is distinct from t.enter_day
         or l.exit_day is distinct from if(p.monthly,t.finish,null)),max(l.exit_day)
         from panel p full join labels l using(id,d,monthly) left join times t on t.dt=p.d""").fetchall()==[(7612689,7612689,0,'2026-02-03')],'起止')
    q("""create temp table needed as select l.id,l.d,l.monthly,p.asof_day,l.entry,l.exit_day,l.enter_state,l.exit_state,
       l.start_check,l.end_check,l.first_line,l.last_line,t.ix
       from labels l join panel p using(id,d,monthly) join times t on t.dt=l.d where l.id in (select id from daily)""")
    return pins
def assess(db):
    q=db.execute
    q("""create temp table links as with event as (select d.*,a.ix j,d.other_bar and d.separate_ranges priority
       from daily d join axis a using(dt)), roles as (
       select n.*,e.dt,e.raw_line,e.source_line,e.side0,e.open_match,e.close_match,e.comparable_open,e.misses_own_range,
         e.outside_open,e.outside_close,e.priority,e.own_bar and e.separate_ranges normal,
         case when e.dt=n.asof_day then 'DECISION' when e.dt=n.entry then 'ENTRY' when e.dt=n.exit_day then 'EXIT'
           when e.dt<n.entry then 'BEFORE_ENTRY' else 'INSIDE' end slot
       from event e join needed n on e.id=n.id and e.j between n.ix+if(n.monthly,0,1) and n.ix+if(n.monthly,22,2))
       select r.*,case when slot='ENTRY' then start_check when slot='EXIT' then end_check end previous_open,
          o.id is not null old_risk,false eligible from roles r left join oldlab o using(id,d,monthly)""")
    check(q("""select count(*)=count(distinct(id,d,monthly,dt)),countif(eligible or
      (not monthly and slot not in ('DECISION','ENTRY')) or (slot='ENTRY' and entry<>dt)
       or (slot='EXIT' and exit_day<>dt) or (slot='INSIDE' and not (entry<dt and dt<exit_day)))
       from links""").fetchall()==[(True,0)],'角色')
    q("""create temp table affected as select id,d,monthly,asof_day,entry,exit_day,old_risk,
      bool_or(slot='DECISION') admission,bool_or(slot='BEFORE_ENTRY') before_entry,
      bool_or(slot='ENTRY') entry_hit,bool_or(slot='EXIT') exit_hit,bool_or(slot='INSIDE') inside_hit,
      count(*) hit_days,false eligible from links where priority group by all""")
    q("""create temp table coverage as select e.id,e.dt,e.raw_line,count(l.d) n,countif(l.slot='ENTRY') entries,
        countif(l.slot='EXIT') exits,false eligible from events0 e left join links l using(id,dt) group by all""")
    check(q("select count(*),sum(n)=(select count(*) from links where priority) from coverage").fetchall()==[(50,True)],'交易日反查')
    return dict(affected=[list(r) for r in q("""select monthly,count(*),countif(admission),countif(entry_hit),countif(exit_hit),
       countif(inside_hit),countif(before_entry),countif(not old_risk),countif(not admission) from affected group by 1 order by 1""").fetchall()],
       endpoints=[list(r) for r in q("""select monthly,slot,count(*),countif(priority),countif(normal),countif(open_match='PEER'),
       countif(open_match='PEER' and outside_open),countif(close_match='PEER' and open_match='OWN'),countif(priority and previous_open=1)
       from links where slot in ('ENTRY','EXIT') group by 1,2 order by 1,2""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('逐日标签位置','links','id,d,monthly,dt'),('重点标签观察','affected','id,d,monthly'),('标签日期反查','coverage','id,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
