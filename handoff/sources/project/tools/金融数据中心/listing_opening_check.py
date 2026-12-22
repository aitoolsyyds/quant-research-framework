"""Recheck listings against raw identities, market observations and distinct reuse histories."""
import csv,gzip,re
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from center import M,V,check,guard,read,sha,external_output_lock
from governance import RULE,WORK,PLAN,SNAP
from evidence import save_new,acquisition
from listing_opening import OUT as SRC,POLICY as BASE
from transfer_opening_check import original,OUT as QA
from nasdaq_status import OUT as NS,SCOPE
from field_lookup import Review
from normalize import connect
from kibot_reference import BRANCH,LEDGER
from session_replay import CAL
SCRIPT=Path(__file__)
OUT=WORK/'新增产品及重码隔离'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐个新增原件分开单位、权证、普通股等原始名称线索。隔离历史异主体重码。构建可独立复验的原始证券日期清单。',
    输入='不匹配清单、官方日表、证券主档 ZIP、价格列式分区、Kibot 三份日线和日历。',
    输出='去重前全部原始引用、唯一代码日、原始类型提示、同名多主体、主档首日冲突、可查待证队列。',
    判断规则='交易所明确的单位、权利、权证按名称标为线索，不按股票大类覆盖。任一跨发行人重码、同码退市或主档冲突均保留原件并隔离。不重新分配申报主体。',
    修复方法='单列名称冲突、整条交易所事件及主档线索。若当前代码另有用途则不复用永久编号。需要独立证券和上市资料才能确认身份。')
def kind(name):
    for pattern,label in [(r'warrants?','WARRANT'),(r'rights?','RIGHT'),(r'units?','UNIT'),
                       (r'preferred|preference','PREFERRED'),(r'when[ -]issued|when[ -]distributed','WHEN_ISSUED'),
                       (r'ETF|fund','FUND'),(r'notes?|debentures?','DEBT'),(r'depositary|ADSs?','DEPOSITARY'),
                       (r'common shares?|common stock|ordinary shares?','COMMON_HINT')]:
        if re.search(r'\b(?:'+pattern+r')\b',name,re.I):return label
    return 'REVIEW'
def run():
    guard(OUT,3<<30)
    fp=SRC/'全量核对.json'
    doc=read(fp);cfg=read(SRC/'范围.json')
    check(sha(fp)=='6469fe5fabffe3ccdbbbb91dd00a008a9315fcf0a2954166f15223975a8ccf7e'
        and sha(SRC/'范围.json')==doc['binding'] and cfg['program']==sha(SCRIPT.with_name('listing_opening.py'))
        and cfg['origin']==sha(QA/'独立核验.json') and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V
        and cfg['ledger']==sha(LEDGER) and all(sha(SRC/k)==h for k,h in doc['files'].items()),'审核范围')
    rows=read(SRC/'交易所差异.json')
    files=read(SRC/'外部行情.json')
    official={};names=defaultdict(set);sources={}
    for lo,_ in SCOPE:
        file=NS/(lo+'.json')
        sources[lo]=sha(file)
        for r in read(file)['records']:
            if r[5]!='Security Additions':continue
            official[(lo,*r[:2])]=r[2:5]
            names[r[3]].add(r[4])
    check(len(official)==sum(read(QA/'独立核验.json')['adds'].values()),'完整日表')
    master=Path(read(SNAP)['tickers']['path'])
    check(sha(master)==acquisition()['tables']['tickers']['sha256'],'主档原件')
    reg={}
    for i,r in original(master):
        if r['table'] not in ('stocks','funds'):continue
        t=r['ticker']
        check(t not in reg,'同码多产品')
        reg[t]=[i,r['table'],'SHARADAR:'+r['permaticker'],r['name'],r['exchange'],r['category'],r['firstpricedate'],r['lastpricedate']]
    with gzip.open(CAL,'rt') as f:calendar=[r['session_date'] for r in csv.DictReader(f)]
    needs=defaultdict(set)
    for row in rows:
        evt=row['event'];t=evt['ticker'];d=evt['date']
        check(official.pop(tuple(evt['source']))==[d,t,evt['name']],'原件行')
        if t in reg:
            check(row['role'] and reg[t][1:]==[row['table']]+row['role'][:6],'原始主档键')
        else:check(not row['role'] and not row['candidate'],'无可用主档')
        needs[t].update(row['dates'])
        if row['boundary']=='BEFORE_FIRST':
            start=row['series'][row['table']]['snapshot'][1]
            check(row['dates']==calendar[calendar.index(d):calendar.index(start)],'新增前区间')
            needs[t].add(start)
    proof=Review()
    with connect() as db:
        db.execute('create temp table inspect(ticker varchar,date varchar)')
        db.executemany('insert into inspect values (?,?)',[(t,d) for t,dates in needs.items() for d in dates])
        present={}
        for product in ('stocks','funds'):
            fileset=[]
            for k,item in proof.cfg['parts'].items():
                if item['table']==product and k[-4:] in ('2024','2025','2026'):
                    check(sha(Path(item['path']))==item['sha256'],'分区漂移')
                    fileset.append(item['path'])
            check(len(fileset)==3,'年度')
            present[product]=set(db.execute('select ticker,date from read_parquet(?,hive_partitioning=false) join inspect using(ticker,date)',[fileset]).fetchall())
    check(set(files)=={'raw','split','full'},'报价口径')
    series=defaultdict(set)
    for mode,v in files.items():
        for t,dates in needs.items():
            path=BRANCH/'raw/kibot'/mode/(t+'.csv')
            check((t in v)==path.exists(),'文件可用')
            if t not in v:continue
            ref=v[t]
            check(str(path)==ref['path'] and sha(path)==ref['digest'],'文件摘要')
            wanted={datetime.fromisoformat(d).strftime('%m/%d/%Y'):d for d in dates}
            seen=set()
            with path.open(newline='') as f:
                for i,r in enumerate(csv.reader(f),1):
                    if r[0] not in wanted:continue
                    d=wanted[r[0]]
                    check(d not in seen and ref['values'][d][:2]==[i,r[1:]],'日期与数值')
                    seen.add(d)
                    op,hi,lo,cl,n=map(Decimal,r[1:])
                    if 0<lo<=min(op,cl)<=max(op,cl)<=hi and n>0:series[t,d].add(mode)
            check(seen==set(ref['values']),'日期遗漏')
    groups=Counter();classified=[];dups=defaultdict(list);targets=set();daily=[]
    for row in rows:
        ev=row['event'];t=ev['ticker'];d=ev['date'];p=ev['source']
        check(not any((t,dt) in v for v in present.values() for dt in row['dates']),'标准行情中已有')
        if row['boundary']=='BEFORE_FIRST':
            check((t,row['series'][row['table']]['snapshot'][1]) in present[row['table']],'首日')
        positive=[dt for dt in row['dates'] if 'raw' in series[t,dt]]
        check(positive==row['unadjusted_positive_days'],'日线口径')
        classification=kind(ev['name'])
        marker=[]
        if len(names[t])>1:marker.append('MULTIPLE_NAMES')
        if row['boundary']=='RETIRED_KEY':marker.append('RETIRED_KEY')
        if row['master_boundary_conflict']:marker.append('BOUNDARY_CONFLICT')
        if row['table'] is None:marker.append('NO_QUOTE_ROLE')
        if classification in ('WARRANT','RIGHT','UNIT'):marker.append('SEPARATE_PRODUCT')
        key=(row['boundary'],classification,'RAW_POSITIVE' if d in positive else 'NO_POSITIVE_BAR')
        groups[key]+=1
        eligible_hint=row['candidate'] if not marker else None
        classified.append(dict(source=p,ticker=t,date=d,role=reg.get(t),title=ev['name'],kind=classification,
           aliases=sorted(names[t]),issues=marker,hint=eligible_hint,external_modes=sorted(series[t,d]),eligible=False))
        if row['boundary']=='BEFORE_FIRST':
            for dt in positive:
                targets.add((row['candidate'],dt,t,d,tuple(p),row['table'],files['raw'][t]['values'][dt][0],row['transfer']))
                dups[t,dt].append(p)
                daily.append([t,dt,p,classification,marker,eligible_hint,sorted(series[t,dt])])
    prior=read(SRC/'可查代码日.json')
    check(len(prior)==len(targets) and targets=={(*r[:4],tuple(r[4]),*r[5:]) for r in prior},'代码日')
    overlap=[[t,d,links] for (t,d),links in sorted(dups.items()) if len(links)>1]
    check(all(t=='CRACU' for t,d,k in overlap) and len(overlap)==21,'重码异常')
    check(any(r['ticker']=='DIRT' and not r['hint'] and 'RETIRED_KEY' in r['issues'] for r in classified) and
        all(not r['hint'] for r in classified if r['ticker'] in ('LOVIU','CRACU')),'隔离反例')
    OUT.mkdir(parents=True,exist_ok=True)
    settings=dict(policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),source=sha(fp),master=sha(master),
        calendar=sha(CAL),exchange=sources,lookup=proof.digest)
    binding=save_new(OUT/'范围.json',settings)
    saved={k:save_new(OUT/k,v) for k,v in [('原件类型和隔离.json',classified),('多重引用.json',overlap),('实际行情对照.json',daily)]}
    stats=dict(total=len(rows),groups=[[*k,v] for k,v in sorted(groups.items())],unique_days=len(dups),references=len(daily),
       distinct_names=sum('MULTIPLE_NAMES' in r['issues'] for r in classified),issues=dict(Counter(i for r in classified for i in r['issues'])),
       candidates=sum(bool(z[5]) for z in daily))
    file=OUT/'独立复核.json'
    print(file,save_new(file,dict(binding=binding,files=saved,stats=stats,eligible=False)),stats['issues'],stats['candidates'])
if __name__=='__main__':
    with external_output_lock(M/'新增证券产品复核.lock'):run()
