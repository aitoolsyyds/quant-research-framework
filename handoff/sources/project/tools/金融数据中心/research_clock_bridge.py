"""Keep historical month-end inputs, next-session pilot decisions and ex-post label evidence in distinct scopes."""
from research_delivery_check import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    PANEL,VERSION,CAL,ARR,TemporaryDirectory,csv,gzip,utc,persist,REPORT as VALID,DEST as G,POLICY as BASE)
from research_gp_clock import REPORT as GP,DIR
from label_inputs import H,REPORT as DATES
from settlement_timing import RESULT as TIMING
from settlement_overlap import OUT as SETTLE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'旧试点时钟隔离'
REPORT=DEST/'截止差异与终止事件.json'
OVERLAP=SETTLE/'历史代码再用与跨来源.json'
POLICY=dict(BASE,目标='统一登记原试点和月末批次的不同冻结时钟，防止按月合并造成提前使用。将缺价端点按实际终止事件去重，复用旧证据。',
 范围='原开发和留出两段合计23200个时间键及全部缺报价端点。旧收益、排名、入选、因子数值均不读取。',
 输入='旧历史面板时间和状态列、月末批次状态、申报锚点、实际日历、分离端点、已有结算时序与报送线索。',
 判断规则='必须精确匹配原观察日、证券、版本和时点，不允许从较晚试点取值。早晚状态差异单列。仅按永久编号、末日和原始退市记录定位终止事件，保留每一个历史窗口。',
 输出='两套截止时间和冲突逐键表。去重事件按原始退市行定位，另保留无主档。输入差异、时点、事后权益互不替代。',
 业务边界='状态一致不验证数值和时点。较晚试点可见不等同月末可见。无主档不猜配。结算条款与支付继续独立验收。只用于核对，禁止作为特征。',
 独立验收='按原始CSV指定列逐行比对日历和时间，SQL独立映射模型与锚点。终止事件与两套历史结算台账逐键核对。')
def pins():
    docs={VALID:'d243263f669e3cfc6f3c176e0aeaf2e7f0dfa0810998e6be68126b4b616f9b60',
       GP:'5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9',
       DATES:'51a4f1d7165c3afbda11461b8db6591d35c542b21fa1502e15e96105b0de7156',
       TIMING:'d66df39c8ad8439dec957858c31dcf1eee2edc839ac1fee520c20d53e5804e95',
       OVERLAP:'a2bcb7227c51be494bdfae8bed302fd6e9d07470e9f056594f96bf9e8c64291c',
       H/'development.csv':'5eafb44f2c2748306f1ef09246934ce34326487bac741e2393d7c9522629c1c4',
       H/'holdout.csv':'a996fcd1a57cc5327ea7b9668171175e071f1dda1100f9fa74ad22301f7f1529',
       H/'冻结规则.json':'919323225da330f489713b0a50f9a227eabbd4535c06c7f03935d1518e175754'}
    for parent,file in [(VALID,'无报价端点.parquet'),(GP,'截止日与备选.parquet')]:
        docs[parent.parent/file]=read(parent)['files'][file]
    for name,h in read(VALID)['source'].items():
        p=Path(name)
        if p==CAL or p==ARR/'交易时钟.parquet' or p.parent.parent==PANEL:docs[p]=h
    check(all(sha(p)==h for p,h in docs.items()),'证据变化')
    return {str(p):h for p,h in docs.items()}
def clocks(db):
    q=db.execute
    q("set timezone='UTC'")
    with gzip.open(CAL,'rt') as f:cal={r['session_date']:r for r in csv.DictReader(f)}
    days=list(cal)
    dates={d:[utc(x) for x in (cut,start,end)] for d,cut,start,end in read(DATES)['dates'] if end}
    check(len(dates)==132,'月末')
    for d,(cut,start,end) in dates.items():
        i=days.index(d)
        check(cut==utc(cal[days[i+1]]['close']) and start==utc(cal[days[i+2]]['open'])
            and end==utc(cal[days[i+22]]['open']),'时段')
    cols=['month_end','security_id','cutoff_utc','eligibility_model_utc','entry_utc','exit_utc',
          'gp_archive_state','gp_archive_reason','gp_archive_assumed_utc','gp_actual_available_utc','momentum_input_archive_utc']
    selected=[];late=set()
    for stage in ['development','holdout']:
        with (H/(stage+'.csv')).open(encoding='utf-8-sig') as f:
            rows=csv.reader(f);head=next(rows);ix=[head.index(k) for k in cols]
            for row in rows:
                d,sid,cut,elig,start,end,g,r,t,actual,mom=[row[j] for j in ix]
                check([utc(cut),utc(start),utc(end)]==dates[d] and utc(elig)==utc(cal[d]['close'])
                    and not actual and (not mom or utc(mom)<=utc(elig)),'试点原始时间')
                if g=='FINITE' and utc(t)>utc(elig):
                    check(utc(t)==utc(cut),'试点超过自身截止');late.add((sid,d))
                selected.append((stage,d,sid,cut,g,r,t or None))
    q("""create temp table pilot as select unnest(?) cohort,unnest(?) d,unnest(?) security_id,
      unnest(?) pilot_utc,unnest(?) gp_state,unnest(?) gp_reason,unnest(?) assumption""",[list(x) for x in zip(*selected)])
    db.read_parquet([str(PANEL/str(y)/'输入状态.parquet') for y in range(2015,2026)]).create_view('a')
    db.read_parquet(str(DIR/'截止日与备选.parquet')).create_view('anchor')
    q("""create temp table bridge as select p.*,a.cutoff_utc frozen_utc,a.b_state batch_state,a.reason batch_reason,
           y.anchor_time,case when a.b_state=p.gp_state then 'SAME_STATUS'
           when p.gp_state='FINITE' then 'ONLY_PILOT_VALUE' when a.b_state='FINITE' then 'ONLY_BATCH_VALUE'
           else 'OTHER_DIFFERENCE' end comparison,false eligible
       from pilot p join a on a.monthly and p.d=a.d and p.security_id='SHARADAR:'||a.id
       left join anchor y on p.d=y.d and p.security_id=y.security_id""")
    check(q("""select count(*),count(distinct(security_id,d)),countif(pilot_utc::timestamptz<=frozen_utc::timestamptz),
        countif(comparison='ONLY_PILOT_VALUE' and (anchor_time is distinct from pilot_utc::timestamptz
         or assumption::timestamptz is distinct from anchor_time or batch_reason is distinct from 'MODEL_ANCHOR_AFTER_CUTOFF'))
         from bridge""").fetchall()==[(23200,23200,0,0)],'主键与截止')
    check(late==set(q("select security_id,d from bridge where comparison='ONLY_PILOT_VALUE'").fetchall()),'晚到键')
    return [list(x) for x in q("""select cohort,comparison,count(*),count(distinct security_id),
         count(distinct d) from bridge group by 1,2 order by 1,2""").fetchall()]
def reconcile(db):
    db.read_parquet(str(G/'无报价端点.parquet')).create_view('g')
    q=db.execute
    expected={(a,b):(c,utc(d).date().isoformat()) for a,b,c,d,*_ in read(TIMING)['observations']}
    check(len(expected)==2033 and set(expected)=={(r[0],r[1]) for r in read(OVERLAP)['windows']},'跨来源证据')
    observed={('SHARADAR:'+str(i),d):(h,e) for i,d,h,e in q("select id,d,hi,exit_day from g where phase='IN_WINDOW'").fetchall()}
    check(expected==observed,'末日与计划退出日')
    q("""create temp table terminal as select id,hi,member_line,count(*) affected,
        countif(not monthly) daily,countif(monthly and phase!='IN_WINDOW') no_entry,
        countif(phase='IN_WINDOW') during_window,countif(enter_state=2) zero_entry,false eligible
        from g where member_line is not null group by id,hi,member_line""")
    result=q("""select count(*),count(distinct member_line),sum(affected),sum(daily),sum(no_entry),
          sum(during_window),sum(zero_entry),countif(affected>1),countif(during_window>1) from terminal""").fetchall()[0]
    check(result[:7]==(2206,2206,4566,2146,387,2033,77) and q('select count(*) from g where member_line is null').fetchall()==[(8,)],str(result))
    return list(result)
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=pins();stats=clocks(db);events=reconcile(db)
        files=persist(db,Path(tmp),[('时钟隔离','bridge','cohort,d,security_id'),('末日复核键','terminal','id,hi,member_line')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
            policy=POLICY,files=files,stats=stats,events=events,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'时钟回读')
        print(REPORT,sha(REPORT),stats,events)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
