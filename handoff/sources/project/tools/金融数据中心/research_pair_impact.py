"""Backreference logged observation keys for identity and quote inputs only, without reading returns."""
from research_delivery import prepare,CAL,csv,gzip
from research_pair_raw import REPORT as RAW
from research_class_overlay import REPORT as OVER,UP
from research_unit_windows import SRC,LANES
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'证券与价格影响'
REPORT=DEST/'四项输入反查.json'
POLICY=dict(BASE,目标='以同日两种实际交易代码的差异定位原模型判定日与用价位置，单独核对完整四价指向对方的高风险观察。',
 输入='原观察和截止时刻、配对日原件复验、旧试算状态、证券分离时间线。标签不进入本程序。',
 范围='旧试算全部四个用途。先核实每个旧键，逐日反查全部可比日线的判定日与高风险日线的用价依赖；分别计数未命中和命中。',
 判断规则='四价均等于另一种证券且双方价格区间分离才归入优先核实。按实际判定日追身份。ROC用当日及第10交易日前，动量用前12个月末，递推从实际种子开始。毛利资产只依赖身份。',
 业务边界='只能追查已冻结旧观察，不能据此改变合资格历史集合。无种子与实际数值分开。判定日已有行情不证明数据当时到达。对同日其他证券不推断错误。',
 输出='配对日判定交集、优先复查窗口、事件未命中信息和原风险范围差异。无未来观察信息。',
 独立验收='分别核每项旧键的实际时间、已存在状态和同日合资格候选数，核滞后和重置边界，另以独立代码重建交集。',
 完成条件='全范围定位且原输入仍保持只读，对应单位和普通股各自记录，不缩减候选集合。')
def init(db):
    pins=prepare(db);q=db.execute
    def add(p,h):
        check(sha(p)==h,'原件 '+p.name);pins[str(p)]=h
    add(RAW,'cf7446dfe34acd643de4dbc0c5790d9e2b450f6aa6a0455e2a5f674139354eec')
    add(OVER,'f3b28eb8fc45a109b56cb315f00e4b29aff9e510980ce8e860de3f9017964a52')
    add(WINDOW,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed')
    for doc,t,k in [(RAW,'raw0','日线独立复核'),(OVER,'over0','观察风险并集'),(WINDOW,'oldscope','用途影响')]:
        p=doc.parent/(k+'.parquet');add(p,read(doc)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date']<='2026-02-03']
    q('create temp table cal as select unnest(?) dt,unnest(?) ix',[days,list(range(len(days)))])
    q("""create temp table months as select max(dt) dt,row_number() over(order by max(dt)) seq
       from cal where dt<'2026' group by left(dt,7)""")
    q("""create temp table hits as select r.*,p.d,p.monthly,p.asof_day,p.cutoff_utc,p.identity_hint,
         p.a_state,p.b_state,other_bar and separate_ranges priority,false can_use
       from raw0 r left join panel p on p.id=r.id and p.asof_day=r.dt""")
    check(q("""select count(distinct(id,dt)),count(distinct(id,d,monthly)) filter(where d is not null)=count(d),
        countif(d is not null and (asof_day<d or left(cutoff_utc,10)<>asof_day)) from hits""").fetchall()==[(16332,True,0)],'资格交集')
    q("""create temp table priority0 as select r.*,c.ix from raw0 r join cal c using(dt)
       where other_bar and separate_ranges""")
    check(q("select count(*) from priority0").fetchall()==[(50,)],'重点')
    cfg=SRC/'范围.json';add(cfg,'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    for lane,purpose in LANES.items():
        paths=[]
        for r in read(cfg)['files'].values():
            if r['lane']!=lane:continue
            p=Path(r['output']['path']);add(p,r['output']['sha256']);paths.append(str(p))
        check(len(set(paths))==132,'试算跨度')
        db.read_parquet(paths,hive_partitioning=False).create_view('old_trial',replace=True)
        col='numerical_state' if lane=='fiscal' else 'numerical_status'
        extra={'fiscal':'','month56':'','price188':',lag_day','price77':',seed_date,prefix_sessions'}[lane]
        q(f"""create temp table {lane} as select split_part(security_id,':',2)::int id,observation_date d,
           cutoff_utc,{col} state0{extra} from old_trial""")
        month=lane in ('fiscal','month56')
        n=346942 if month else 7265747
        check(q(f"""select count(*),countif(t.id is null or p.id is null or t.state0 is null)
           from {lane} t full join (select id,d,cutoff_utc from panel where monthly=?) p using(id,d,cutoff_utc)""",
           [month]).fetchall()==[(n,0)],'旧键 '+lane)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table roles as
       select id,d,dt,unnest(if(monthly,['MOM12_1','GP_AT'],['ROC10','NATR14'])) purpose,'POOL' role0
         from hits where priority and d is not null
       union all select r.id,t.d,r.dt,'ROC10',if(t.d=r.dt,'CLOSE','LAG') from price188 t
         join priority0 r on r.id=t.id and r.dt in (t.d,t.lag_day)
       union all select r.id,t.d,r.dt,'NATR14',if(r.dt=t.seed_date,'SEED','RECURSION')
         from price77 t join priority0 r on r.id=t.id and t.seed_date<=r.dt and r.dt<=t.d
       union all select r.id,t.d,r.dt,'MOM12_1','MONTH_END' from month56 t join months b on t.d=b.dt
         join priority0 r on r.id=t.id join months a on a.dt=r.dt and b.seq-a.seq between 1 and 12""")
    q("""create temp table keyed as with merged as (
       select id,d,dt,purpose,bool_or(role0='POOL') pool,max(nullif(role0,'POOL')) quote_role
          from roles group by 1,2,3,4), trials as ("""+" union all ".join(
       f"select id,d,cutoff_utc,state0,'{purpose}' purpose from {lane}" for lane,purpose in LANES.items())+""")
       select k.*,r.side0,r.raw_line,t.state0,p.asof_day,p.cutoff_utc,
         t.state0 in ('VALID','FINITE') numeric_old,coalesce(o.admission,false) old_pool,
         o.id is not null prior_scope,e.candidate before_candidate,false eligible
       from merged k join priority0 r using(id,dt) join trials t using(id,d,purpose)
       join panel p on p.id=k.id and p.d=k.d and p.monthly=(k.purpose in ('MOM12_1','GP_AT')) and p.cutoff_utc=t.cutoff_utc
       left join oldscope o on o.id=k.id and o.d=k.d and o.purpose=k.purpose
       left join over0 e on e.id=k.id and e.d=k.d and e.purpose=k.purpose""")
    check(q("""select count(distinct(id,d,dt,purpose))=count(*),sum(pool::int+(quote_role is not null)::int)=(select count(*) from roles),
        countif(eligible or dt>asof_day or pool and dt<>asof_day or quote_role is not null and dt>d)
        from keyed""").fetchall()==[(True,True,0)],'角色')
    q("""create temp table coverage as select r.*,count(distinct(k.id,k.d,k.purpose)) filter(where k.id is not null) n,
          countif(k.pool) admits,countif(k.quote_role is not null) uses_n,countif(k.numeric_old) has_value
       from priority0 r left join keyed k using(id,dt) group by all""")
    return dict(issues=[list(x) for x in q("""select purpose,count(distinct(id,d)),count(distinct(id,d)) filter(where pool),
       count(distinct(id,d)) filter(where quote_role is not null),count(distinct(id,d)) filter(where numeric_old),
       count(distinct(id,d)) filter(where numeric_old and not prior_scope),count(distinct(id,d)) filter(where pool and not old_pool)
       from keyed group by 1 order by 1""").fetchall()],
       dates=list(q("""select count(*),countif(n=0),countif(has_value>0) from coverage""").fetchall()[0]),
       pool=[list(x) for x in q("""select monthly,count(*),countif(priority),countif(own_bar and separate_ranges)
          from hits where d is not null group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('资格日位置','hits','id,dt,d,monthly'),('四项用途位置','keyed','id,d,purpose,dt'),('重点交易日','coverage','id,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
