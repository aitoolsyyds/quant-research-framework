"""Reconcile actual observation clocks with original keys and source action ZIPs; keep outcomes isolated."""
from collections import Counter
import io,zipfile
from datetime import timezone

from research_delivery import (utc,received,B,M,O,V,guard,check,read,sha,external_output_lock,Path,
    WORK,PLAN,RULE,SNAP,save_new,connect,PANEL,VERSION,CAL,SCRIPT as BUILDER,DEST as ARR,REPORT as PRIOR,
    POLICY as BASE,TemporaryDirectory,csv,gzip,datetime,timedelta,UTC,ROLES,persist)
from research_panel import SRC
from label_open_checks import REPORT as LABEL,DEST as AFTER
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'截止与缺失端点'
REPORT=DEST/'到达独立回读.json'
POLICY=dict(BASE,目标='复验全部时间边界，分清截止时已知信息与事后缺失报价。利用供应商原件解释端点缺失范围，禁止推算交易或收益。',
 输入='528 个旧模型范围文件、冻结观察、分离标签端点、交易日历、主档和公司行动两个原包。',
 判断规则='按交易时段原始开盘的UTC时刻反推纽约两次预计时刻。复验日频次日截止和月末当日截止。仅对缺失端点比较最后报价日、退市事件和截止先后。保留所有零量和未知。',
 业务边界='后见的退市日或缺报价不改变历史候选。无进入报价不等于零收益，无退出报价须另核对价与现金流。与其他版本和对照源分别判断。',
 输出='截止及到达时钟的交叉比对、两次原包拆分对照、原证券身份及缺失端点回查。只在收益观察目录保存事后结果。',
 完成条件='原始模型与每个截止日、每个端点逐键匹配，同日线索和来源相符。分开记录持有中断和进入前缺报价，不签发研究合格。')
def test(packs):
    timezone8=timezone(timedelta(hours=8))
    for v,pack in packs.items():
        for need in [ROLES,tuple(pack)]:
            t=max(datetime.fromisoformat(pack[k]['received']) for k in need)
            for delta in [-1,0,1]:
                cut=t+timedelta(microseconds=delta)
                got=received(v,pack,need,cut.astimezone(timezone8).isoformat())
                check(got['received_by_cutoff']==(delta>=0) and not got['eligible'],'边界')
            other=next(b for b in packs if b!=v)
            for rows,c in [({},t.isoformat()),(pack,t.replace(tzinfo=None).isoformat()),
                             ({**pack,'stocks':packs[other]['stocks']},t.isoformat())]:
                try:received(v,rows,need,c)
                except ValueError:continue
                raise AssertionError('缺表、时区或版本未拒绝')
def raw(t):
    with zipfile.ZipFile(read(SNAP)[t]['path']) as z:
        name,=z.namelist()
        with z.open(name) as f:
            yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'))
def bind(db):
    check(sha(PRIOR)=='efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'
        and sha(LABEL)=='c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107','输入回执')
    doc=read(PRIOR);test(doc['batches'])
    scope=SRC/'范围.json'
    refs={**doc['source'],str(PRIOR):sha(PRIOR),str(BUILDER):doc['program'],str(LABEL):sha(LABEL),
      str(scope):'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e'}
    paths={};inputs=read(scope)['files']
    for a in inputs.values():
        k=a['scope'];paths.setdefault(a['lane'],[]).append(k['path']);refs[k['path']]=k['sha256']
    names={'s':ARR/'交易时钟.parquet','f':ARR/'同日线索.parquet','moves':ARR/'事件回查.parquet','b':AFTER/'端点核查.parquet'}
    for v,p in names.items():refs[str(p)]=(doc if v!='b' else read(LABEL))['files'][p.name]
    check(len(inputs)==528 and all(sha(Path(p))==h for p,h in refs.items()),'原始回执或范围变更')
    for v,p in names.items():db.read_parquet(str(p)).create_view(v)
    db.read_parquet([str(PANEL/str(y)/'输入状态.parquet') for y in range(2015,2026)]).create_view('panel')
    q=db.execute
    for lane in ['price188','price77','month56','fiscal']:
        month=lane in ('month56','fiscal')
        db.read_parquet(paths[lane],hive_partitioning=False).create_view('model_keys',replace=True)
        check(len(paths[lane])==132 and q("""with x as (select split_part(security_id,':',2)::int id,observation_date d,
          cutoff_utc from model_keys), y as (select id,d,cutoff_utc from panel where monthly=?)
          select count(*),countif(x.id is null or y.id is null) from x full join y using(id,d,cutoff_utc)""",
          [month]).fetchall()==[(346942 if month else 7265747,0)],'原键 '+lane)
    return refs
def verify_schedule(db):
    q=db.execute
    with gzip.open(CAL,'rt') as file:days={r['session_date']:r for r in csv.DictReader(file)}
    ordered=sorted(days);months=sorted({k[:7] for k in ordered})
    last={d[:7]:d for d in ordered}
    def instant(d):return datetime.fromisoformat(days[d]['open'])
    totals=Counter()
    for month,d,asof,c,n,price,lag,first,second,early in q("select * from s").fetchall():
        i=ordered.index(d);t=ordered[i+2];cut=datetime.fromisoformat(c)
        check(asof==ordered[i+int(not month)] and price==(last[months[months.index(d[:7])-1]] if month else d),'交易日')
        check(cut==datetime.fromisoformat(days[asof]['close'])+timedelta(seconds=1)
              and cut-instant(asof)==timedelta(hours=3.5 if early else 6.5,seconds=1),'半日或截止')
        check(instant(price)+timedelta(hours=14)==cut+timedelta(seconds=lag)
              and instant(asof)+timedelta(hours=8)==cut+timedelta(seconds=first)
              and instant(asof)+timedelta(hours=14)==cut+timedelta(seconds=second)<instant(t),'UTC')
        totals[str(month)]+=n
    check(totals=={'True':346942,'False':7265747},'日历范围')
    check(q("""with a as (select monthly,d,cutoff_utc,asof_day,count(*) n from panel group by all)
          select count(*) from a full join s using(monthly,d,cutoff_utc,asof_day,n) where a.d is null or s.d is null""").fetchall()==[(0,)],'按日逐键')
    check(q("""select count(*),countif(a.id is null or b.id is null or b.eligible or b.entry<=a.asof_day or
             (a.monthly and b.exit_day<=b.entry)) from panel a full join b using(monthly,d,id)""").fetchall()==[(7612689,0)],'标签边界')
def verify_events(db):
    q=db.execute
    m={};ids=set()
    for row in raw('tickers'):
        if row['table']!='stocks':continue
        k=row['ticker'];i=int(row['permaticker'])
        check(k not in m and i not in ids,'主档碰撞');ids.add(i);m[k]=(i,row['lastpricedate'])
    q('create temp table original_master as select unnest(?) id,unnest(?) hi,unnest(?) ticker',
          [[v[0] for v in m.values()],[v[1] for v in m.values()],list(m)])
    # Match the raw action's primary ticker and counterparty separately, retaining all distinct keys.
    rec=[];delists={}
    for line,r in enumerate(raw('actions'),2):
        d=r['date'];k=r['ticker'];c=r['contraticker'];a=r['action']
        if not '2015-01-01'<=d<='2026-02-03':continue
        if k in m and a=='delisted':delists[m[k][0],d]=line
        for sym,leg,other in [(k,'direct',c),(c,'other',k)]:
            if sym not in m or (leg=='other' and c in ('','N/A',k)):continue
            g='ADJUSTMENT' if a in ('dividend','adrratiosplit','split','spinoffdividend') else (
              'REFERENCE' if a in ('sicchangeto','relation','sicchangefrom') else 'IDENTITY_REVIEW')
            rec.append((m[sym][0],d,sym,a,other,leg,g))
    q("""create temp table actual as select distinct unnest(?) id,unnest(?) asof_day,unnest(?) symbol,
       unnest(?) as action,unnest(?) other,unnest(?) leg,unnest(?) grp""",[list(x) for x in zip(*rec)])
    q('create temp table matched as select * from actual semi join panel using(id,asof_day)')
    check(not q("""(select * from matched except all select * from moves) union all
        (select * from moves except all select * from matched) limit 1""").fetchall(),'两侧事件')
    q("""create temp table links as select id,asof_day, countif(grp='IDENTITY_REVIEW')>0 id_change,
        countif(grp='ADJUSTMENT')>0 adjustment,countif(grp='REFERENCE')>0 other_event from matched group by 1,2""")
    check(q("""with a as (select p.id,p.d,p.monthly,p.asof_day,p.identity_hint,
           coalesce(l.id_change,false) id_change,coalesce(l.adjustment,false) adjustment,coalesce(l.other_event,false) other_event
           from panel p left join links l using(id,asof_day) where l.id is not null or
           p.identity_hint not in ('CHANGE_PAIR','LAST_VENUE_ONLY'))
           select count(*),countif(a.id is null or f.id is null) from a full join f using(id,d,monthly,asof_day,
           identity_hint,id_change,adjustment,other_event)""").fetchall()==[(46897,0)],'完整复验队列')
    q('create temp table terminal as select unnest(?) id,unnest(?) hi,unnest(?) member_line',
      [[k[0] for k in delists],[k[1] for k in delists],list(delists.values())])
    q("""create temp table gaps as select b.id,b.d,b.monthly,a.asof_day,b.entry,b.exit_day,b.enter_state,b.exit_state,
         m.ticker,m.hi,t.member_line,case when m.hi is null then 'NO_MASTER' when m.hi<a.asof_day then 'BEFORE'
          when m.hi=a.asof_day then 'CUTOFF_DAY' when m.hi<b.entry then 'BEFORE_ENTRY'
          when m.hi<b.exit_day then 'IN_WINDOW' else 'OTHER' end phase,false eligible
          from b join panel a using(id,d,monthly) left join original_master m using(id) left join terminal t using(id,hi)
          where enter_state in (1,5) or exit_state in (1,5)""")
    stats=[list(r) for r in q("""select monthly,phase,count(*),countif(enter_state=1),countif(exit_state=1),
           countif(member_line is not null),countif(enter_state=2) from gaps group by 1,2 order by 1,2""").fetchall()]
    check(q("""select count(*),count(distinct(id,d,monthly)),countif(enter_state=1 and hi>=entry),
         countif(exit_state=1 and hi>=exit_day),countif(enter_state=5) from gaps""").fetchall()==[(4574,4574,0,0,8)],str(stats))
    return stats
def run():
    guard(OUT,8<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=bind(db);verify_schedule(db);stats=verify_events(db)
        files=persist(db,Path(tmp),[('无报价端点','gaps','monthly,d,id')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
           policy=POLICY,files=files,stats=stats,columns=['monthly','phase','n','entry_missing','exit_missing','delist_line','zero_entry'],
           eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'独立回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
