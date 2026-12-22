"""Reconcile actual historical price endpoints on class-risk observations, without computing signals."""
from research_unit_windows import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as WINDOW, SRC,CAL,csv,gzip,POLICY as BASE)
from research_span import STOCKS,MASTER
from center import O
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'旧试算报价'
REPORT=DEST/'两用途原行回查.json'
POLICY=dict(BASE,目标='将ROC和月动量股类疑点逐键定位到真实读取的交易日、原件和更新快照。仅核输入，不计算指标。',
 输入='旧试算回执与行号，旧分桶与原始行情，冻结交易历，新股票报价，风险时段。',
 判断规则='按交易日重建滞后日和12个月末；逐位置核实际行、价格和缺口，以原始行号复读。将资格日和行情风险分开。',
 业务边界='同价不等于同证券或历史可见。不同快照价格差不自动判错，不将缺口按零填充。',
 输出='分位置记录、逐观察差异，保留新旧版本。不得放行或改原始记录。',
 独立验收='核位置和日期、有效值与缺口、风险掩码。再从原件与证券类别按用途独立复查。',
 完成条件='全部风险观察的分母和实际读取位置守恒，无未记录键差、重跑一致。')
def prepare(db):
    pins={}
    def add(p,h):
        if str(p) not in pins:pins[str(p)]=sha(p)
        check(pins[str(p)]==h,'源变化 '+p.name)
    add(WINDOW,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed')
    add(MASTER,read(WINDOW)['source'][str(MASTER)])
    db.read_parquet(str(MASTER)).create_view('master')
    for name,t in [('用途影响','imp'),('证据区间','seg')]:
        r=WINDOW.parent/(name+'.parquet')
        add(r,read(WINDOW)['files'][r.name]);db.read_parquet(str(r)).create_view(t)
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
    add(CAL,d['calendar']['sha256'])
    with gzip.open(CAL,'rt') as f: days=[r['session_date'] for r in csv.DictReader(f)]
    check(days==sorted(set(days)),'交易日')
    ends=list({d[:7]:d for d in days}.values())
    q=db.execute
    q('create temp table sessions(dt varchar, earlier varchar)')
    q('insert into sessions select unnest(?),unnest(?)',[days[10:],days[:-10]])
    add(SRC/'范围.json',read(WINDOW)['source'][str(SRC/'范围.json')])
    for lane in ('price188','month56'):
        paths=[]
        for r in read(SRC/'范围.json')['files'].values():
            if r['lane']!=lane:continue
            path=Path(r['output']['path']);add(path,r['output']['sha256']);paths.append(str(path))
            rec=path.with_suffix('.json');add(rec,r['receipt']);b=read(rec)
            cfg=path.parent/'输入.json';add(cfg,b['binding']);v=read(cfg)
            check(b['sha256']==r['output']['sha256'] and v.get('price',v.get('prices'))==pins[str(a)],'旧回执')
            if lane=='month56':
                m=next(j for j,s in enumerate(ends) if s[:7]==r['month'])
                check(b['endpoint_dates']==ends[m-12:m],'月末序列')
        check(len(set(paths))==len(paths)==132,'月份')
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    q('create temp table months(dt varchar, ds varchar[])')
    q('insert into months select unnest(?),unnest(?)',[ends[12:],[ends[i-12:i] for i in range(12,len(ends))]])
    add(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    paths=[]
    for k,h in read(STOCKS)['files'].items():
        if any(f'/year={yr}/' in k for yr in range(2014,2026)):add(Path(k),h);paths.append(k)
    check(len(paths)>=12,'新版行情')
    db.read_parquet(paths,hive_partitioning=False).create_view('curr')
    q("""create temp table origin as select file_row_number pos,ticker,date,close,closeadj
        from read_parquet(?,file_row_number=true) where ticker in (select distinct ticker from trial_bars
        where permaticker in (select id from imp))""",[d['source']['path']])
    return pins,d['snapshot_id']
def reconcile(db):
    q=db.execute
    q("""create temp table endpoints as with p as (
        select * from imp where purpose in ('ROC10','MOM12_1'))
        select i.*,t.formula_version,unnest([1,2]) flag,unnest([lag_day,i.d]) dt,
          unnest([lag_source_row_id,current_source_row_id]) pos,unnest([lag_close,current_close]) px
        from p i join price188 t on security_id='SHARADAR:'||i.id and observation_date=i.d
         and t.cutoff_utc=i.cutoff_utc and numerical_status=i.old_state
        join sessions c on c.dt=i.d and earlier=lag_day where not i.monthly
        union all
        select i.*,t.formula_version,unnest([2048,1024,512,256,128,64,32,16,8,4,2,1]),
           unnest(c.ds),unnest(source_row_ids),unnest(closeadj)
        from p i join month56 t on security_id='SHARADAR:'||i.id and observation_date=i.d
         and t.cutoff_utc=i.cutoff_utc and numerical_status=i.old_state
        join months c on c.dt=i.d where i.monthly and len(source_row_ids)=12 and len(closeadj)=12""")
    check(q('select count(*),count(distinct(id,d,purpose,flag)) from endpoints').fetchall()==[(207418,207418)],'实取位置')
    q("""create temp table rows0 as with b as (
        select e.*,m.ticker,s.sym,s.lo,s.hi,t.source_row_id,t.ticker is distinct from m.ticker and t.source_row_id is not null symbol_changed,t.ticker bucket_sym,o.ticker original_sym,
          o.date original_day,if(e.monthly,t.closeadj,t.close) bucket_px,
          if(e.monthly,o.closeadj,o.close)::double raw_px,if(e.monthly,x.closeadj,x.close)::double current_px,
          x.ticker is not null current_row
        from endpoints e join master m on m.permaticker=e.id
        left join seg s on s.id=e.id and s.lo<=e.dt and e.dt<s.hi
        left join trial_bars t on t.permaticker=e.id and t.date=e.dt::date
        left join origin o on o.pos=e.pos left join curr x on x.ticker=m.ticker and x.date=e.dt)
        select *,case when pos is null and not current_row then 'BOTH_MISSING'
          when pos is null then 'ADDED' when not current_row then 'REMOVED'
          when px is distinct from current_px then 'CHANGED' else 'SAME' end delta from b""")
    test=q("""select count(*),countif(pos is distinct from source_row_id or px is distinct from bucket_px
        or px is distinct from raw_px or ((flag & price_mask)>0)<>(lo is not null)
        or (pos is not null and (original_day is distinct from dt or original_sym is null
                                    or bucket_sym is distinct from original_sym))) from rows0""").fetchall()
    check(test==[(207418,0)],'旧输入对应 '+str(test))
    q("""create temp table perkey as select id,d,purpose,old_state,admission,asof_day,cutoff_utc,formula_version,
        count(*) n,count(pos) n_present,bit_or(if(lo is null,0,flag)) flags,bit_or(if(pos is null,flag,0)) missing,
        bit_or(if(delta in ('ADDED','REMOVED','CHANGED'),flag,0)) delta_flags,
        countif(symbol_changed) renamed,countif(delta='ADDED') added,countif(delta='REMOVED') removed,countif(delta='CHANGED') changed,false eligible
        from rows0 group by all""")
    check(q("""select count(*),countif(n<>if(purpose='ROC10',2,12) or old_state='VALID' and n<>n_present)
        from perkey""").fetchall()==[(54114,0)],'逐用途')
    return [list(r) for r in q("""select purpose,old_state,count(*),sum(n),sum(n_present),sum(added),sum(removed),
       sum(changed),countif(delta_flags>0),countif(admission),sum(renamed) from perkey group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,old=prepare(db);stats=reconcile(db)
        files=persist(db,Path(tmp),[('价格端点','rows0','id,d,purpose,flag'),('观察差异','perkey','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['purpose','old_state','n','positions','present','added','removed','changed','affected','admission','symbol_changes'],
           baseline=old,purpose=['ROC10','MOM12_1'],eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
