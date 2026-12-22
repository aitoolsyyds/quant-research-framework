"""Independently verify the split chain, then test each step against six consecutive sessions."""
from collections import defaultdict,Counter
from fractions import Fraction as R
from decimal import Decimal,localcontext
from tempfile import TemporaryDirectory
import csv,gzip
from research_split_events import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,K,MASTER,VERSION,YEARS,QUOTES,persist,F,inputs,REPORT as TRACE,DEST as E,POLICY as BASE)
from research_span import CAL
from research_price_reference import original
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'拆股独立回读'
REPORT=DEST/'事件边界与回放.json'
POLICY=dict(BASE,目标='按独立算法复验事件、原始报价差异及诊断依据。用连续交易日区分单日震荡和持续的相对变化。',
 输入='已验日线、声明事件、独立请求原始文件、Kibot已核逐日收盘和原始交易日历。范围包括资料截止前全部股票拆股；六日验证限2014年以来日历内。',
 判断规则='用有理数独立判断相对变化。事件前三个交易日及当日起三个交易日分别对照S和K的比值。测试单位倍率和事件倍率两种假设。在1%差异筛查区间内，只记录唯一可行者。缺报价、零量及临近其他事件另列，历史换码仍按日线证据另查。',
 容差='每个交易日用0.99至1.01的闭区间约束相对比例。边界重叠时保留两种假设。不得把合并、换码和不同股份拼接作为更正。',
 输出='事件前后分组依据及全量按日复核，不回填较早交易日。',
 独立验收='原件行按不同方式解析，用直接除法验证相对比例；新旧结论和多日敏感性分别保存，不按多数投票。',
 完成条件='所有原有候选与日线逐键比对，SEC已确认的三个参照日单列，保留例外。')
def load(db):
    refs,paths=inputs()
    refs[str(TRACE)]='4bfbdb0ead6cad07248a9e6e0ee12033c6389d96cf1d6caecc82bad03b9217bc'
    refs[str(CAL)]='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
    for name,file in [('a','事件序列'),('b','日线诊断')]:
        p=E/(file+'.parquet');refs[str(p)]=read(TRACE)['files'][p.name]
        db.read_parquet(str(p)).create_view(name)
    cfg=read(F/'规则与范围.json')['files']['stocks']
    refs.update({k:v for k,v in cfg.items() if 'year=2026/' in k})
    check(all(sha(Path(k))==h for k,h in refs.items()),'证据变动')
    db.read_parquet([p for p in cfg if p in refs],hive_partitioning=False).create_view('s')
    db.read_parquet(str(K/'split.parquet')).create_view('kb')
    return refs
def independently(r,download):
    if r['primary_state']!='SPLIT_STEP':return 'MISSING_PRIMARY_STEP'
    if not download:return 'NO_REFERENCE'
    if download<r['date']:return 'AFTER_DOWNLOAD'
    if r['reference_state'] not in ('NO_RELATIVE_STEP','SPLIT_STEP'):return 'UNSETTLED'
    before=R(r['prior_nominal'])/R(r['prev_raw'])
    after=R(r['nominal'])/R(r['event_raw'])
    within=lambda x:R(99,100)<=x<=R(101,100)
    if not within(before/after):return 'RAW_SHIFT'
    rel=(R(r['prior_split'])/R(r['prev_adjusted']))/(R(r['split_px'])/R(r['event_adjusted']))
    fits={v for v,f in [('SPLIT_STEP',R(1)),('NO_RELATIVE_STEP',R(r['factor']))] if within(rel/f)}
    if fits!={r['reference_state']}:return 'UNSETTLED'
    return 'SAME_STEP' if 'SPLIT_STEP' in fits else 'DIFFERENT_STEP'
def periods(db):
    meta=read(K/'规则与范围.json')['sources']['split']
    original_events=read(F/'stocks.json')['rows']
    events={(r['ticker'],r['date']):r for r in original_events}
    groups=defaultdict(list)
    for t,d in events:groups[t].append(d)
    catalog={}
    for t,d,kind,f,scale,basis,late,unknown,download in db.execute('select * from a').fetchall():
        check(download==meta.get(t,{}).get('downloaded_at_utc','')[:10],'快照')
        active=[events[t,x] for x in groups[t] if x>=d]
        check(independently(events[t,d],download)==kind and f==events[t,d]['factor'],'事件')
        cnt=Counter();ratio=R(1)
        for e in active:
            state=independently(e,download);cnt[state]+=1
            if state in ('DIFFERENT_STEP','AFTER_DOWNLOAD'):ratio*=R(e['factor'])
        check(basis==cnt['DIFFERENT_STEP'] and late==cnt['AFTER_DOWNLOAD'] and
           unknown==len(active)-basis-late-cnt['SAME_STEP'] and R(scale)==ratio,'未来区间')
        catalog[t,d]=(kind,R(f))
    check(len(events)==len(catalog)==13438,'全表')
    return catalog
def feasible(samples,f):
    values=[x/f if j<3 else x for j,x in enumerate(samples)]
    return max(values)*99<=min(values)*101
def test():
    for f in [R(10),R(1,5),R(4)]:
        probe=[f]*3+[R(1)]*3
        check(feasible(probe,f) and not feasible(probe,1),'正反向边界')
    check(feasible([R(99)]*3+[R(101)]*3,1) and not feasible([R(99)]*3+[R(102)]*3,1),'精度边界')
    check(feasible([R(1)]*6,1) and feasible([R(1)]*6,R(101,100)),'倍率重叠')
def adjacent(db,events):
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014-01-01'<=r['session_date']<='2026-11-27']
    index={d:i for i,d in enumerate(days)}
    q=db.execute
    q('create temp table cal as select unnest(?) d,unnest(?) i',[days,list(range(len(days)))])
    q("""create temp table points as
       with selected as (select a.ticker,a.event_day,c.i start_i,c.i+unnest(range(-3,3)) i
         from a join cal c on a.event_day=c.d)
       select p.ticker,p.event_day,p.i-p.start_i j,c.d,s.close px,k.ref_close other,s.volume,k.flags
         from selected p join cal c using(i) left join s on s.ticker=p.ticker and s.date=c.d
         left join kb k on k.ticker=p.ticker and k.date=c.d""")
    samples=defaultdict(dict)
    for t,d,j,day,px,other,v,flags in q('select * from points').fetchall():
        check(days[index[d]+j]==day and j not in samples[t,d],'时序')
        samples[t,d][j]=(day,px,other,v,flags)
    rows=[];counts=Counter()
    for (t,d),(step,f) in events.items():
        vals=samples[t,d]
        if len(vals)!=6:status='OUT_OF_RANGE'
        elif any((t,x[0]) in events for j,x in vals.items() if j):status='OTHER_EVENT'
        elif any(not px or other is None or flags&15 for day,px,other,v,flags in vals.values()):status='NO_PAIR'
        elif any(Decimal(v)==0 or flags&16 for day,px,other,v,flags in vals.values()):status='ZERO'
        else:
            ratios=[R(vals[j][2])/R(vals[j][1]) for j in range(-3,3)]
            flat=feasible(ratios,1);change=feasible(ratios,f)
            status='AMBIGUOUS' if flat and change else 'SAME_STEP' if flat else 'DIFFERENT_STEP' if change else 'UNSTABLE'
        rows.append((t,d,step,status));counts[step,status]+=1
    q('create temp table assess as select unnest(?) ticker,unnest(?) event_day,unnest(?) step,unnest(?) six_days',[list(g) for g in zip(*rows)])
    return [[*k,n] for k,n in sorted(counts.items())]
def replay(db):
    original(db)
    db.read_parquet([str(QUOTES/y/'四价证据.parquet') for y in YEARS]).create_view('linked')
    rec=db.execute("""select b.ticker,b.d,b.next_event,b.basis,b.residual,b.large_bits,orig.ordinal,
       s.open,s.high,s.low,s.close,r.op,r.hi,r.lo,r.cl,r.ordinal,
       e.event_day,e.scale_text,e.different,e.late,e.unresolved
       from b asof left join a e on b.ticker=e.ticker and b.d<e.event_day
       join linked orig on orig.id=b.id and orig.d=b.d join s on s.ticker=b.ticker and s.date=b.d join ref r on r.ticker=b.ticker and r.date=b.d""")
    total=0;explained=0
    while chunk:=rec.fetchmany(30000):
        for row in chunk:
            t,d,nxt,mode,saved,bits,no=row[:7]
            ordinal,day,scale,change,late,missing=row[15:]
            check(nxt==day and no==ordinal,'日期及原行')
            expected=('NO_LATER_EVENT' if not day else 'INCOMPLETE_CHAIN' if missing else 'BOTH' if change and late
                 else 'DOWNLOAD_GAP' if late else 'SPLIT_BASIS' if change else 'MATCHING_STEPS')
            check(mode==expected,'诊断')
            def calc(multiplier):
                return sum(1<<j for j,(x,y) in enumerate(zip(row[7:11],row[11:15]))
                     if not (Decimal('0.99')*y<=Decimal(x)*multiplier<=Decimal('1.01')*y))
            check(calc(1)==bits,'初筛')
            if mode in ('BOTH','DOWNLOAD_GAP','SPLIT_BASIS'):
                check(calc(Decimal(scale))==saved,'复验')
                explained+=int(bool(bits&14) and not saved&14)
            else:check(saved is None,'缺口')
            total+=1
    check((total,explained)==(952657,261131),'计数')
    return [total,explained]
def run():
    guard(OUT,10<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp,localcontext() as ctx:
        ctx.prec=192
        refs=load(db);test();events=periods(db);stats=adjacent(db,events)
        print('events',len(events),flush=True)
        audited=replay(db)
        checks=[list(r) for r in db.execute("""select ticker,event_day,step,six_days from assess where
          (ticker,event_day) in (('AAPL','2020-08-31'),('TSCO','2024-12-20'),('LRCX','2024-10-03')) order by 1""").fetchall()]
        check(len(checks)==3,'对照')
        files=persist(db,Path(tmp),[('事件敏感性','assess','ticker,event_day'),('六日对照','points','ticker,event_day,j')])
        doc=dict(program=sha(SCRIPT),snapshot=V,manual=VERSION,version=RULE,plan=sha(PLAN),policy=POLICY,source=refs,
          files=files,stats=stats,controls=checks,replayed=audited,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),audited,checks)
if __name__=='__main__':
    with external_output_lock(M/'首批拆股诊断.lock'):run()
