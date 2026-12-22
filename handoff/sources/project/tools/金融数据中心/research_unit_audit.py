"""Reconstruct window membership from calendar positions. Keep endpoint evidence separate from input-side rows."""
from collections import defaultdict
from research_unit_replay import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRIOR,POLICY as BASE,WINDOW,bind)
from research_unit_windows import CAL,gzip,csv,SRC,LANES
from label_open_checks import REPORT as LABEL
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'股类与标签时段'
REPORT=DEST/'用途与独立端点.json'
POLICY=dict(BASE,目标='不依赖旧程序的范围连接，按每日历重放股类区间的资格、价格位置，再查收益观察的进入与退出。事实与提示分列。',
 范围='旧版五用途全部观察键。价格从2014预热期开始，独立回查期末，收益延伸至2026年2月3日。只查上游固定区间，不扩大为全面资格。',
 输入='历史股类证据区间、独立开盘日期、528个旧试算的状态列和时钟。复核不读取收益或原因子数值。',
 判断规则='按日历逐日建立证券区间位置。ROC两端、动量十二个月末、NATR前缀逐位置核对。进入为观察后第2个交易日，日频判定后1日、月末判定后2日。独立检查进入前、进入、月度持有中和观察后第22日退出。日频没有设定退出规则。',
 输出='所有潜在用途汇总、原始非空和缺值分列，标签逐键入口独立保存，未经允许不参与特征。',
 业务边界='输入交集不代表旧数值确实错误。MISSING_SEED 无实际递推数值。历史已验证且未命中的区间不受本项影响，仍需满足其他用途条件。',
 独立验收='复核起始、末端、同代码不同证券、月末延迟及跨年。未来观测只作标签审查。逐键差集与原始分母均须一致。',
 完成条件='观察键、窗口和端点按实际来源对齐，保留缺证和日频未定义的退出范围。')
def sources(db):
    pins=bind(db)
    check(sha(PRIOR)=='f6bb7941799e14fe78e381c7132f352537e564f52ada335c40f2bf6be60fb914'
       and sha(LABEL)=='c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107','独立版本')
    for f,t,name in [(PRIOR,'urgent','递推起点审核'),(LABEL,'labels','端点核查'),
        (WINDOW,'refs','窗口反查'),(WINDOW,'impact','用途影响')]:
        p=f.parent/(name+'.parquet');check(sha(p)==read(f)['files'][p.name],'文件')
        pins[str(f)]=sha(f);pins[str(p)]=sha(p);db.read_parquet(str(p)).create_view(t)
    return pins
def equal(db,a,b):
    check(not db.execute(f'({a} except all {b}) union all ({b} except all {a}) limit 1').fetchall(),'逐键差异')
def verify(db):
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if r['session_date']>='2014-01-01']
    ix={d:i for i,d in enumerate(days)}
    ends=list({d[:7]:d for d in days}.values())
    m_ends={d:[ix[ends[m-k]] for k in range(1,13)] for m,d in enumerate(ends) if m>=12}
    q=db.execute
    keys=defaultdict(list)
    for i,a,b in q("select id,lo,hi from seg order by id,lo").fetchall():
        keys[i].append((a,b))
    check(len(ix)==len(days) and days==sorted(days) and days.index('2018-01-02')==1007,'交易轴')
    expected=[]
    for i,a in keys.items():
        for lo,hi in a:
            indices=[k for k,d in enumerate(days) if lo<=d<hi]
            if indices:expected.append((i,lo,hi,indices))
    q("""create temp table locations as select id,lo,hi,unnest(locs) ordinal from
         (select unnest(?) id,unnest(?) lo,unnest(?) hi,unnest(?) locs)""",[list(z) for z in zip(*expected)])
    q("create temp table axis as select unnest(?) d,unnest(?) ordinal",[days,list(range(len(days)))])
    q("""create temp table idx as select p.id,p.d,p.monthly,p.asof_day,a.ordinal i,
      if(a.ordinal<1007,0,1007) seed,c.ordinal j from panel p join axis a using(d)
      join axis c on p.asof_day=c.d where p.id in (select id from seg)""")
    q("""create temp table end_positions as select d,unnest(locs) ordinal,unnest(range(12)) shift_n from
         (select unnest(?) d,unnest(?) locs)""",[list(m_ends),list(m_ends.values())])
    q("""create temp table prefixes as select id,lo,hi,ordinal,ordinal>=1007 later,
       count(*) over(partition by id,lo,ordinal>=1007 order by ordinal) accum from locations""")
    q("""create temp table hit as with positions as (
       select k.id,k.d,k.monthly,k.asof_day,l.lo,l.hi,true decision,0 mask,0 n from idx k
         join locations l on l.id=k.id and k.j=l.ordinal
       union all select k.id,k.d,k.monthly,k.asof_day,l.lo,l.hi,false,if(l.ordinal=k.i,2,1),0 from
         (select *,unnest([i-10,i]) pos from idx where not monthly) k
         join locations l on l.id=k.id and l.ordinal=k.pos
       union all select k.id,k.d,k.monthly,k.asof_day,l.lo,l.hi,false,1<<e.shift_n::int,0 from idx k
         join end_positions e using(d) join locations l on l.id=k.id and l.ordinal=e.ordinal where k.monthly
       union all select j.id,j.d,j.monthly,j.asof_day,p.lo,p.hi,false,0,p.accum from
         (select k.*,s.lo from idx k join seg s using(id) where not k.monthly) j
         asof join prefixes p on p.id=j.id and p.lo=j.lo and p.later=(j.seed>0) and j.i>=p.ordinal)
       select id,d,monthly,asof_day,lo,hi,bool_or(decision) admission,bit_or(mask) bits,max(n) prefix_n
       from positions group by 1,2,3,4,5,6""")
    equal(db,'select * from hit','select id,d,monthly,asof_day,lo,hi,at_decision,mask,prefix_count from refs')
    q("""create temp table by_key as select id,d,monthly,asof_day,bool_or(admission) a,
      bit_count(bit_or(bits)) m,sum(prefix_n) n from hit group by 1,2,3,4""")
    cfg=read(SRC/'范围.json')['files'];stats=[]
    for lane,purpose in LANES.items():
        paths=[r['output']['path'] for r in cfg.values() if r['lane']==lane]
        db.read_parquet(paths,hive_partitioning=False).create_view('old',replace=True)
        col='numerical_state' if lane=='fiscal' else 'numerical_status'
        monthly=lane in ('fiscal','month56')
        n='0' if lane=='fiscal' else 'n' if lane=='price77' else 'm'
        equal(db,f"""select k.id,k.d,k.monthly,k.asof_day,k.a,{n},o.{col},o.cutoff_utc from by_key k
          join old o on o.security_id='SHARADAR:'||k.id and o.observation_date=k.d
          where k.monthly={monthly} and (k.a or {n}>0)""",
          f"select id,d,monthly,asof_day,admission,used_days,old_state,cutoff_utc from impact where purpose='{purpose}'")
        stats.append(list(q("""select purpose,count(*),countif(old_state in ('VALID','FINITE')),
         countif(not admission and old_state in ('VALID','FINITE')),countif(old_state='MISSING_SEED')
         from impact where purpose=? group by purpose""",[purpose]).fetchall()[0]))
    equal(db,"select id,d from urgent","select id,d from impact where purpose='NATR14' and old_state='VALID' and not admission")
    return stats
def labels(db):
    q=db.execute
    check(q("""select count(*),countif(p.id is null or b.id is null or b.entry<=p.asof_day or b.eligible
        or (p.monthly and (b.exit_day<=b.entry or b.exit_day is null))) from labels b full join panel p
        using(id,d,monthly)""").fetchall()==[(7612689,0)],'收益标签分母')
    q("""create temp table checks as select b.id,b.d,b.monthly,p.asof_day,b.entry,b.exit_day,b.enter_state,b.exit_state,
      a.ordinal start_i,z.ordinal stop_i,c.ordinal decision_i from labels b join panel p using(id,d,monthly)
      join axis a on b.entry=a.d left join axis z on b.exit_day=z.d join axis c on c.d=p.asof_day
      where b.id in (select id from seg)""")
    check(q("""select count(*),countif(start_i<>decision_i+if(monthly,2,1) or (monthly and stop_i is distinct from start_i+20) or (not monthly and stop_i is not null)) from checks""").fetchall()==[(635378,0)],'标签日期')
    q("""create temp table end_risk as with bound as (
      select id,lo,min(ordinal) ll,max(ordinal) rr from locations group by id,lo)
      select b.id,b.d,b.monthly,b.asof_day,b.entry,if(b.monthly,b.exit_day,null) exit_day,b.enter_state,
        if(b.monthly,b.exit_state,null) exit_state,bool_or(decision_i between ll and rr) admission,
        bool_or(start_i between ll and rr) entry_hint,
        bool_or(b.monthly and decision_i+1 between ll and rr) before_entry,
        if(b.monthly,bool_or(stop_i between ll and rr),null) exit_hint,
        if(b.monthly,bool_or(ll<stop_i and rr>start_i and stop_i>start_i+1),null) inside_hint,false eligible
      from checks b join bound using(id)
      where decision_i between ll and rr or (b.monthly and decision_i+1 between ll and rr) or (ll<=if(b.monthly,stop_i,start_i) and rr>=start_i)
      group by b.id,b.d,b.monthly,b.asof_day,b.entry,b.exit_day,b.enter_state,b.exit_state""")
    for which,expr in [('entry','entry_hint'),('exit_day','exit_hint'),('asof_day','admission')]:
        cond='b.monthly and ' if which=='exit_day' else ''
        equal(db,f"""select distinct b.id,b.d,b.monthly from checks b join seg s on b.id=s.id
         where {cond}s.lo<=b.{which} and b.{which}<s.hi""",f'select id,d,monthly from end_risk where {expr}')
    equal(db,"""select distinct b.id,b.d from checks b join axis a on a.ordinal=b.start_i-1 join seg s on b.id=s.id
       where b.monthly and a.d>=s.lo and a.d<s.hi""",'select id,d from end_risk where before_entry')
    equal(db,"""select distinct b.id,b.d from checks b join seg s on b.id=s.id where b.monthly and b.entry<s.hi and b.exit_day>s.lo and
       exists(select 1 from axis a where a.d>b.entry and a.d<b.exit_day and a.d>=s.lo and a.d<s.hi)""",
       'select id,d from end_risk where inside_hint')
    check(not q('select 1 from end_risk where eligible or (not admission and not before_entry and not entry_hint and not coalesce(exit_hint or inside_hint,false)) limit 1').fetchall(),'多余')
    return [list(x) for x in q("""select monthly,count(*),countif(admission),countif(entry_hint),countif(exit_hint),
      countif(inside_hint),countif(not admission),countif(entry_hint and enter_state=0),countif(exit_hint and exit_state=0),countif(before_entry)
      from end_risk group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,8<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=sources(db);stats=verify(db);outcomes=labels(db)
        files=persist(db,Path(tmp),[('收益观察股类风险','end_risk','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
          policy=POLICY,files=files,stats=stats,columns=['purpose','affected','numeric','numeric_lookback_only','missing_seed'],
          labels=outcomes,label_fields=['monthly','n','decision','entry','exit','inside','later_only','entry_present','exit_present','before_entry'],
          eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats,outcomes)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
