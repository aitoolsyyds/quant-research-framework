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
from research_sibling_lookup import PINS,VINTAGE,COMP,VOL,PROOF,RAW,SIB
from research_separation_audit import SRC,REPORT as SA
from research_panel import RESULT
def panel(db,pins):
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    info=read(pin(SRC/'范围.json','23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e'))['files'].values()
    for lane in ['price188','price77','month56','fiscal']:
        paths=[str(pin(Path(x['output']['path']),x['output']['sha256'])) for x in info if x['lane']==lane]
        check(len(set(paths))==len(paths)==132,lane)
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    paths=[]
    for y,h in read(pin(RESULT,'2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262'))['parts'].items():
        p=RESULT.parent/y
        paths.append(str(pin(p/'输入状态.parquet',read(pin(p/'摘要.json',h))['file'])))
    check(len(paths)==11,'年度')
    db.read_parquet(paths,hive_partitioning=False).create_view('base')
    pin(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:days=[x['session_date'] for x in csv.DictReader(f)]
    db.execute("""create temp table sessions as select dt,row_number() over(order by dt) seq,
        max(dt) over(partition by left(dt,7))=dt monthend from (select unnest(?) dt)""",[days])
    db.execute("""create temp table months as select dt,list(dt) over(order by dt rows between 12 preceding and 1 preceding) dates0
        from sessions where monthend""")
DEST=OUT/'行情修订实际窗口'
REPORT=DEST/'双版价格引用.json'
POLICY=dict(BASE,目标='对照历史输入原行，按各用途实际字段追踪双编号报价修订及量精度影响。',
 范围='双编号原件覆盖范围、旧池2015至2025日月观察。月度含12个检查位置，日频按公式种子或端点。',
 输入='两版行情、实际输入528个分区、历史配对面板和交易日历、复验队列。',
 业务边界='只读影响定位。不以历史可算推定有效。新旧号码未对齐时不推定无变动，成交量与价格独立。',
 判断规则='区分价格、历史行号、范围缺口及成交量误判。NATR 窗口包含种子，首缺后单独标注。动量中间月为完整性检查。',
 容差='精确十进制比较来源；旧输入浮点值仅核原位，行号不容偏差。',
 输出='原键、引用、去重复验并集。缺值、已有队列及未涉及的旧键均保留。',
 核验依据='两版原件行、旧输入行号、按交易日序号和自然月分别推导引用。',
 独立验收='对全部引用按位置逆算交易日、种子和自然月，核对原面板与去重前后总数。')
def init(db):
    pins={}
    panel(db,pins)
    sources(db,pins,[(COMP,PINS[COMP],[('双开盘分层','c0')]),(VOL,PINS[VOL],[('旧诊断替代','fix')]),
      (RAW,PINS[RAW],[('双版位置','lin')]),(SIB,PINS[SIB],[('双编号行情','b')]),
      (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',[('复验并集','p0')])])
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table delta as select c.id,c.dt,c.event_line,c.ticker,c.pos,c.old_line,c.new_line,c.vintage,
        c.cl,b.c latest_close,l.prior_adj,l.adj,c.cl<>b.c roc_diff,l.prior_adj<>l.adj mom_diff,
        c.hi<>b.h or c.lo<>b.l or c.cl<>b.c natr_diff,c.vintage in ('KEY','BUCKET_GAP') location_gap,
        coalesce(f.false_zero,false) false_zero,coalesce(f.false_zero and f.new_day<>f.prior_day,false) revised_day,
        c.old_volume=0 and c.v>0 volume_revision
        from c0 c join b using(id,dt,event_line) join lin l on l.ev=c.event_line and l.dt=c.dt and not l.unit0
        left join fix f on f.id=c.id and f.dt=c.dt
        where c.vintage<>'ANCHORS_AGREE' or l.prior_adj<>l.adj or f.false_zero or c.cl<>b.c or c.hi<>b.h or c.lo<>b.l""")
    counts=facts("""select count(*),count(distinct(id,dt)),count(distinct id),countif(false_zero),countif(revised_day),
        countif(roc_diff),countif(mom_diff),countif(natr_diff),countif(location_gap),countif(volume_revision) from delta""")[0]
    print('行情',counts,flush=True)
    check(counts[0]==counts[1] and counts[3:5]==[673,262] and counts[-1]==8,'原件')
    for lane in ('price188','month56','price77'):
        q(f"""create temp table t{lane} as select * exclude(security_id,observation_date),
           cast(split_part(security_id,':',2) as int) id,observation_date d from {lane}
           where security_id in (select 'SHARADAR:'||id from delta)""")
    q("""create temp table slots as
        select id,d,'ROC10' purpose,numerical_status st,unnest([lag_day,d]) dt,unnest([lag_source_row_id,current_source_row_id]) ref,
          unnest([lag_close,current_close]) val0,unnest([10,0]) back0
        from tprice188 union all
        select id,d,'MOM12_1',numerical_status,unnest(m.dates0),unnest(source_row_ids),unnest(closeadj),unnest(range(12,0,-1))
        from tmonth56 join months m on m.dt=d""")
    q("""create temp table refs as
        select s.id,s.d,s.purpose,s.dt,s.st,s.back0,s.ref,s.val0,
        case when s.purpose='ROC10' then k.roc_diff else k.mom_diff end price_diff,
        case when s.purpose='ROC10' or s.back0 in (1,12) then 'ENDPOINT' else 'COVERAGE' end role0,
        k.location_gap,k.false_zero,k.revised_day,k.volume_revision,k.vintage,
        s.ref is distinct from k.pos mismatch
        from slots s join delta k using(id,dt)
        union all
        select n.id,n.d,'NATR14',k.dt,n.numerical_status,d.seq-t.seq,null,null,k.natr_diff,
         case when k.dt=n.seed_date then 'SEED' when k.dt=n.first_missing_day then 'FIRST_GAP'
          when k.dt>n.first_missing_day then 'AFTER_GAP' else 'PREFIX' end,
         k.location_gap,k.false_zero,k.revised_day,k.volume_revision,k.vintage,false
        from tprice77 n join delta k on n.id=k.id and k.dt between n.seed_date and n.d
        join sessions t on t.dt=k.dt join sessions d on d.dt=n.d""")
    # Inverse expansion of source dates independent of input lists.
    q("""create temp table reverse_refs as
        select k.id,n.d,'NATR14' purpose,k.dt from delta k join sessions t using(dt)
        join tprice77 n on n.id=k.id join sessions r on r.dt=n.d
        where r.seq-t.seq between 0 and n.prefix_sessions-1
        union all select k.id,r.d,'ROC10',k.dt from delta k join sessions t using(dt)
        join tprice188 r on r.id=k.id join sessions u on u.dt=r.d where u.seq-t.seq in (0,10)
        union all select k.id,m.d,'MOM12_1',k.dt from delta k join sessions t using(dt)
        join tmonth56 m on m.id=k.id where t.monthend and datediff('month',k.dt::date,m.d::date) between 1 and 12""")
    keys='select id,d,purpose,dt from refs'
    gaps=facts(f"""select purpose,count(*),min(d),max(d) from (({keys} except all from reverse_refs)
        union all (from reverse_refs except all {keys})) group by 1""")
    print('反查',gaps,flush=True)
    check(not gaps,'日历')
    qa=facts("""select purpose,count(*),countif(mismatch),countif(ref is null),
         countif(ref is not null and not mismatch and abs(val0-(case when purpose='ROC10' then cl else prior_adj end)::double)>1e-10)
         from refs join delta using(id,dt) group by 1 order by 1""")
    print(qa,flush=True)
    check(not any(row[-1] for row in qa),'原值')
    q("""create temp table affected as select id,d,purpose,st,count(*) hits0,
         bool_or(price_diff is true and role0 not in ('AFTER_GAP','COVERAGE')) price_path,
         bool_or(price_diff is true) price_any,bool_or(location_gap or mismatch) gap0,
         bool_or(false_zero) volume_precision,bool_or(revised_day) revised_day,
         bool_or(volume_revision is true) volume_revision
         from refs group by 1,2,3,4""")
    q("""create temp table impact as select id,d,purpose,b.asof_day,coalesce(p.in_old,false) in_old,
        a.st,a.hits0,a.price_path,a.price_any,a.gap0,a.volume_precision,a.revised_day,a.volume_revision,false eligible
        from (select *,true in_old,p0.asof_day previous_day from p0) p full join affected a using(id,d,purpose)
        left join base b on b.id=coalesce(a.id,p.id) and b.d=coalesce(a.d,p.d)
        and b.monthly=(coalesce(a.purpose,p.purpose) in ('MOM12_1','GP_AT'))""".replace('select id,d,purpose,b.', 'select coalesce(a.id,p.id) id,coalesce(a.d,p.d) d,coalesce(a.purpose,p.purpose) purpose,b.'))
    check(facts("""select count(*)=count(distinct(id,d,purpose)),countif(in_old),countif(asof_day is null),
      countif(eligible) from impact""")==[[True,722902,0,0]],'复验')
    return dict(source_counts=counts,source_positions=qa,reverse_diff=gaps,scope=facts("""select purpose,count(*),
        count(hits0),countif(st='VALID'),countif(price_any),countif(price_path),countif(price_path and st='VALID'),
        countif(gap0),countif(volume_precision),countif(revised_day),countif(volume_revision),countif(not in_old)
        from impact group by 1 order by 1"""),by_role=facts("""select purpose,role0,count(*),countif(price_diff),countif(mismatch)
        from refs group by 1,2 order by 1,2"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("源键","delta","id,dt"),("引用","refs","id,d,purpose,dt"),("复验并集","impact","id,d,purpose")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
