"""Tie scope restrictions to the actual quote rows read by the earlier trial; never recalculate any factor."""
from research_unit_replay import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
  VERSION,TemporaryDirectory,persist,REPORT as PRIOR,SOURCE,WINDOW,POLICY as BASE)
from research_unit_audit import REPORT as CHECKED
from research_panel import SRC
from research_span import STOCKS,CAL
from center import O
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'旧行情用途限制'
REPORT=DEST/'股类历史用途限制.json'
POLICY=dict(BASE,目标='验证旧NATR试算是否实际使用普通股可分开交易前报价。对用途和输入绑定单独提出限制，不改变供应商价格、正式状态或旧试算。',
 输入='旧快照64个行情分桶和原始行号、两个种子与方法、研究窗口、证券级分离与独立申报日期。新旧行情逐字段分别比较。',
 判断规则='从旧试算固定开始日与原始行号重建真实读取范围。第一日仅用收盘，之后用高低收。逐键比较源报价、分桶与新版。单独交易前有输入即标记该用途失效。原件日期冲突单列。',
 输出='旧原始价格逐行位置、旧试算逐键用途限制及时间冲突。F只指该观察使用普通股连续NATR输入不成立，E指披露日期冲突，P仍待查。仅做复核层。',
 业务边界='日期一致或两个快照值相同不能保证股类正确，不改变原始数值。未证实同日成交不能按0推定。不得对旧结果直接改种子或复用同代码另一主体。',
 独立验收='用旧原始Parquet零基行号、交易日、种子、独立受理时刻、分类及新版报价核对。核跨2018重置边界、重复登记和中断。后续修复要有独立报价依据。',
 完成条件='全部固定范围逐项对账，有禁用理由且可定位到真实输入。修复仍需重验相关窗口和用途，未核实不放行。')
def prepare(db):
    pins={}
    def add(p,h):
        check(sha(p)==h,'源变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'f6bb7941799e14fe78e381c7132f352537e564f52ada335c40f2bf6be60fb914')
    add(CHECKED,'f80e75184ac7d6d924ec05993f20bf1e96266106ec2fca71b49e683ae246c893')
    for ref in (SOURCE,WINDOW):add(ref,read(PRIOR)['source'][str(ref)])
    for r,t,k in [(SOURCE,'traces','逐日时段'),(SOURCE,'seed_keys','种子交集'),(PRIOR,'review','递推起点审核')]:
        p=r.parent/(k+'.parquet');add(p,read(r)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    f=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    add(f,'d9725d41187cdb734621dcb000046b8208dae6f3716a7861c7d132794209676d')
    p=Path(read(f)['price']['path']);add(p,read(f)['price']['manifest_sha256'])
    d=read(p);a=O.parent/'因子历史库/公共输入/行情核对/full-daily-v1-r2/行情核对.json'
    add(a,'2e9e7ebf8609f559eec8bbf54c5772597f968a37ddbb7e2889ec5f799d381c9d')
    ledger=a.parent/'输入摘要.json';add(ledger,read(a)['input_sha256'])
    check(read(a)['snapshot']==d['snapshot_id'] and not any(read(a)['mismatches'].values()) and
       d['calendar']['sha256']==sha(CAL),'旧输入')
    for k,h in read(ledger).items():add(Path(k),h)
    paths=[item['path'] for item in d['partitions']]
    check(len(paths)==64 and set(paths+[d['source']['path']])<=set(pins),'原行情')
    db.read_parquet(paths,hive_partitioning=False).create_view('trial_bars')
    db.execute("create temp table origin as select file_row_number pos,ticker,date,high,low,close,volume from read_parquet(?,file_row_number=true) where ticker in (select distinct ticker from traces)",[d['source']['path']])
    versions={'2014-01-02':'fe1bb38c694e7b64233203dd025aeae46e034eb58ffc503999f02e0f776ff6b4',
              '2018-01-02':'c9523eef00ca5f92d0955927af605e4eadd0b0c439ec90356021fc18944c28be'}
    add(SRC/'范围.json',read(WINDOW)['source'][str(SRC/'范围.json')])
    paths=[];known=set()
    for r in read(SRC/'范围.json')['files'].values():
        if r['lane']!='price77':continue
        path=Path(r['output']['path']);add(path,r['output']['sha256']);paths.append(str(path))
        cfg=path.parent/'输入.json';seed='2014-01-02' if r['month']<'2018' else '2018-01-02'
        if seed in known:
            check(str(cfg) in pins,'试算版本');continue
        add(cfg,versions[seed]);v=read(cfg)
        check(v['seed']==seed and v['period']==14 and v['reset'] is False and v['files'][str(a)]==sha(a)
           and v['scope']=='MODELED_ONLY','种子')
        for k,h in v['files'].items():
            if Path(k).name in ('price_grid.py','natr_history.py'):add(Path(k),h)
        known.add(seed)
    check(known==set(versions) and len(paths)==132,'月份')
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    add(STOCKS,read(SOURCE)['source'][str(STOCKS)])
    db.read_parquet([k for k in read(STOCKS)['files'] if k in read(SOURCE)['source']],hive_partitioning=False).create_view('curr')
    for k,h in read(STOCKS)['files'].items():
        if k in read(SOURCE)['source']:add(Path(k),h)
    return pins,d['snapshot_id']
def reconcile(db):
    q=db.execute
    q("""create temp table obs as select r.*,k.cutoff_utc,t.prefix_sessions,t.formula_version,t.numerical_status,t.first_missing_day
        from review r join seed_keys k using(id,d,seed,asof_day,prior_sym) left join trial t on t.security_id='SHARADAR:'||r.id and t.observation_date=r.d and t.seed_date=r.seed
        and t.cutoff_utc=k.cutoff_utc""")
    check(q("""select count(*),count(distinct(id,d)),countif(numerical_status is distinct from 'VALID'
       or first_missing_day is not null or prefix_sessions<15) from obs""").fetchall()==[(12783,12783,0)],'旧递推')
    q("""create temp table rows0 as with cases as (select distinct id,seed,earliest,latest,priority from obs)
       select c.*,t.ticker,t.dt,t.prior_sym,t.vendor_day,s.source_row_id,s.zero_volume,
         if(t.dt=c.seed,'CLOSE','HLC') fields_used,t.dt<c.earliest pre_common,
         s.ticker=o.ticker and s.date::varchar=o.date and s.close=o.close::double
           and s.high=o.high::double and s.low=o.low::double and s.volume=o.volume::double raw_ok,
         s.close=x.close::double and (t.dt=c.seed or (s.high=x.high::double and s.low=x.low::double)) same_inputs,
         false eligible from cases c join traces t using(id) left join trial_bars s
         on s.permaticker=c.id and s.date=t.dt::date left join origin o on s.source_row_id=o.pos
         left join curr x on x.ticker=t.ticker and x.date=t.dt where t.dt>=c.seed""")
    check(q("""select count(*),count(distinct(id,dt)),countif(raw_ok is distinct from true or same_inputs is null),
        countif(pre_common) from rows0""").fetchall()==[(sum(x[4] for x in read(SOURCE)['stats']),)*2+(0,2)],'逐行核实')
    check(q("""select source_row_id,dt,fields_used,zero_volume from rows0 where pre_common order by dt""").fetchall()
       ==[(30289978,'2014-01-02','CLOSE',False),(30111378,'2014-01-03','HLC',True)],'种子位置')
    q("""create temp table limits as with coverage as (
        select id,max(dt) last_day,countif(pre_common) early_n,countif(not same_inputs) changed_n,
        countif(zero_volume) zero_n,count(*) slots from rows0 group by 1)
        select o.id,o.d,o.asof_day,o.cutoff_utc,o.seed,o.formula_version,o.prefix_sessions,
         o.earliest,o.latest,o.vendor_day,o.priority,o.text_review,o.predecessor,o.report_received,
         c.* exclude(id),case when early_n>0 then 'F' when earliest<>latest then 'E' else 'P' end class_state,
         false eligible from obs o join coverage c using(id)""")
    check(not q("""select 1 from limits where d<last_day or prefix_sessions<slots or eligible
        or (class_state='F')<>(priority='SEED_BEFORE_COMMON')
        or (class_state='E')<>(priority='DATE_CONFLICT') limit 1""").fetchall(),'用途')
    return [list(r) for r in q("""select class_state,count(*),count(distinct id),min(d),max(d),countif(changed_n>0)
        from limits group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,old=prepare(db);stats=reconcile(db)
        files=persist(db,Path(tmp),[('历史分桶原行','rows0','id,dt'),('递推股类限制','limits','id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['class_state','n','ids','first','last','price_revision_impact'],
           baseline=old,purpose='NATR14',eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
