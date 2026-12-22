"""Replay the venue links from raw paired actions, ZIP identities and separate price generations."""
import csv,io,zipfile,gzip,re
from collections import defaultdict,Counter
from pathlib import Path
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,RULE,PLAN,SNAP
from evidence import save_new,acquisition
from transfer_opening import OUT as SRC,POLICY as BASE
from opening_archive_check import OUT as RUN
from opening_archives import OUT as ARCH
from nasdaq_cross import OUT as X
from nasdaq_cross_check import OUT as XC
from nasdaq_status import OUT as NS,SCOPE
from field_lookup import Review
from normalize import connect
from session_replay import CAL
SCRIPT=Path(__file__)
OUT=WORK/'转板独立证据'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='验证转场全量分母、重复转场覆盖区间、版本差异和交易所原始新增日的可观测报价。',
    判断规则='原始转出与转入必须同时存在。后续转场切断前条场所线索。新旧包起点分别核到永久号。未给出历史区间的同名键不代表同一股票。',
    输出='逐转板原件定位、有效比较范围、旧包代码、首条报价、主档和版本差异。逐新增证券的准确键与候选别名观测。',
    独立验收='从原始 ZIP 逐条重组转场和档案证券编号，按版本查首次观察。证券新增用交易所核定序号、独立历史区间及标准分区复核。')
def original(path):
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as raw:
        stream=io.TextIOWrapper(raw,encoding='utf-8-sig',newline='')
        yield from enumerate(csv.DictReader(stream,strict=True),1)
def load():
    cfg=read(SRC/'范围.json')
    index=read(SRC/'转板核验.json')
    check(sha(SRC/'转板核验.json')=='42d9a0324cf4bc484783376be0eda180dc4f5405d4c1a6cd3c98aac69238dac9' and
        index['binding']==sha(SRC/'范围.json') and cfg['program']==sha(SCRIPT.with_name('transfer_opening.py')) and
        cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE and
        all(sha(SRC/(n+'.json'))==v for n,v in index['refs'].items()),'核查版本')
    proof=read(RUN/'独立回放.json')
    rec=read(RUN/'范围.json')
    check(sha(RUN/'独立回放.json')=='c0eb1324b4aaa3efef40499fa70dccb0b53dd721f74f71b76d37961900fce131'
        and proof['binding']==sha(RUN/'范围.json') and rec['source']==sha(ARCH/'首日原件.json') and
        rec['program']==sha(SCRIPT.with_name('opening_archive_check.py')) and rec['rule']==RULE and rec['plan']==sha(PLAN)
        and rec['snapshot']==V and sha(ARCH/'范围.json')==read(ARCH/'首日原件.json')['binding'],'回放')
    versions={}
    for h,r in read(ARCH/'首日原件.json')['versions'].items():
        check(sha(RUN/(h+'.json'))==proof['results'][h] and sha(ARCH/r['file'])==r['sha256'],'档案改动')
        versions[h]=read(ARCH/r['file'])['symbols']
    return versions
def actions():
    path=Path(read(SNAP)['actions']['path'])
    check(sha(path)==acquisition()['tables']['actions']['sha256'],'行动版本')
    pairs=defaultdict(dict);listed=defaultdict(list);aliases=defaultdict(list)
    for n,row in original(path):
        key=row['date'],row['ticker']
        a=row['action']
        if a in ('exchangefrom','exchangeto'):
            check(a not in pairs[key] and row['contraticker']=='N/A','非唯一转场')
            pairs[key][a]=[n,row['contraname'],row['name']]
        if a=='listed':listed[key].append([n,row['contraticker']])
        if a in ('tickerchangefrom','tickerchangeto'):aliases[key[1]].append((key[0],row['contraticker']))
    check(set(pairs)=={(d,t) for d,t,*_ in read(SRC/'转板配对.json')} and len(pairs)==len(read(SRC/'转板配对.json')),'分母')
    links=[]
    for d,t,s,src,dst,stage in read(SRC/'转板配对.json'):
        a=pairs[d,t]
        check(a['exchangeto'][1]==dst and a['exchangefrom'][1]==src,'转场市场')
        links.append([d,t,s,stage,a['exchangefrom'],a['exchangeto']])
    return links,listed,aliases,sha(path)
def masters():
    from symbol_sources import archives
    inputs=archives('tickers')
    versions={}
    for label,item in inputs.items():
        path=Path(item['path'])
        check(sha(path)==item['digest'],'主档')
        by_id={};by_name={}
        for n,r in original(path):
            if r['table']!='stocks':continue
            sid='SHARADAR:'+r['permaticker']
            check(sid not in by_id and r['ticker'] not in by_name,'主档代码')
            by_id[sid]=dict(row=n,ticker=r['ticker'],cik=r['secfilings'].split('CIK=')[-1] or None,
                first=r['firstpricedate'],category=r['category'],last=r['lastpricedate'],cusips=r['cusips'],name=r['name'])
            by_name[r['ticker']]=sid
        versions[label]=by_id,by_name
    return versions,inputs
def transfers(data,days):
    masters_by_id,refs=masters()
    links,listings,aliases,h=actions()
    current,names=masters_by_id['snapshot']
    legacy=read(ARCH/'范围.json')['inputs']
    before={(r['date'],r['ticker']):r for r in read(SRC/'转板领先.json')}
    check(len(before)==len(read(SRC/'转板领先.json')),'领先键')
    review=[]
    changed={}
    for d,t,sid,stage,origin,destination in reversed(links):
        end=changed.get((sid,t))
        changed[sid,t]=d
        if t in names:
            m=current[names[t]]
            first=m['first']
            check(names[t]==sid and (d<first)==(stage=='BEFORE_START'),'转场首日判断')
        if stage!='BEFORE_START':continue
        z=before.pop((d,t))
        a=z['identity']
        check(sid==a['sid']==names[t] and origin[1]==z['origin'] and destination[1:]==[z['destination'],z['transition']]
            and all(a[k]==m[k] for k in ('first','category','name','cusips')) and (a['cik'] or None)==m['cik'],'原件主档')
        check(z['sessions']==days[days.index(d):days.index(first)] and d<first,'首日之前')
        check([b for n,b in listings[first,t]]==z['listed'],'上市行动')
        alternatives=sorted(({t,*z['listed']}|{b for dt,b in aliases[t] if d<=dt<=first})-{'N/A',''})
        check(alternatives==z['aliases'],'代码线索')
        timeline={}
        for label,(ids,_) in masters_by_id.items():
            ticker=ids.get(sid,{}).get('ticker')
            tables={}
            for table,keys in legacy.items():
                if label not in keys:continue
                digest=keys[label]['digest']
                entry=data[digest].get(ticker)
                tables[table]=[digest,entry[:4] if entry else None]
            timeline[label]=dict(identity=ids.get(sid),series=tables)
        check(timeline['snapshot']['series']['stocks'][1][1]==first,'新包首日')
        review.append(dict(date=d,ticker=t,security_id=sid,next_transfer=end,exclusive_end=min(end,first) if end else first,
            origin=origin,destination=destination,listed=listings[first,t],versions=timeline,eligible=False))
    check(not before,'漏查')
    return links,review[::-1],refs,h
def additions():
    audit=Review()
    locator={};links={};sources={}
    for lo,hi in SCOPE:
        root=X/lo;doc=read(root/'窗口.json')
        check(sha(root/'窗口.json')==read(XC/(lo+'.json'))['window'] and sha(root/'状态.json')==doc['forward']
            and sha(NS/(lo+'.json'))==doc['source'],'历史关系')
        sources[lo]=sha(XC/(lo+'.json'))
        for r in read(NS/(lo+'.json'))['records']:
            if r[5]=='Security Additions':locator[lo,*r[:2]]=r[2:5]
        for r in read(root/'状态.json'):
            if r['kind']=='Security Additions':links[lo,*r['row']]=r['interval_ids']
    rows=read(SRC/'实际新增.json')
    check(len(rows)==len(locator)==len(links),'交易所分母')
    actual=defaultdict(set)
    with connect() as db:
        db.execute('create temp table wanted(ticker varchar,date varchar)')
        db.executemany('insert into wanted values (?,?)',sorted({(t,z['date']) for z in rows for t in [z['ticker'],*z['alternatives']]}))
        for table in ('stocks','funds','daily'):
            paths=[]
            for k,part in audit.cfg['parts'].items():
                if part['table']==table and k[-4:] in ('2024','2025','2026'):
                    check(sha(Path(part['path']))==part['sha256'],'报价区间')
                    paths.append(part['path'])
            check(len(paths)==3,'年度数量')
            for t,d in db.execute('select ticker,date from read_parquet(?,hive_partitioning=false) join wanted using (ticker,date)',[paths]).fetchall():
                check(table not in actual[t,d],'重复')
                actual[t,d].add(table)
    stats=Counter()
    for z in rows:
        key=tuple(z['source']);d=z['date'];t=z['ticker']
        check(locator.pop(key)==[d,t,z['name']] and links.pop(key)==z['candidates'],'交易所行')
        seen=actual[t,d]
        check(seen==set(z['observed']) and all(actual[a,d]==set(v) for a,v in z['alternatives'].items()),'报价事实')
        if seen&{'stocks','funds'}:label='SAME_KEY_WITH_HINT' if z['candidates'] else 'SAME_KEY_NO_INTERVAL'
        elif any(actual[a,d]&{'stocks','funds'} for a in z['alternatives']):label='OTHER_KEY_WITH_HINT'
        else:label='NO_OBSERVATION'
        check(label==z['status'],'分类')
        stats[label]+=1
    return dict(stats),audit.digest,sources
def run():
    guard(OUT,3<<30)
    versions=load()
    check(sha(CAL)==read(CAL.with_name('calendar_provenance.json'))['sha256'],'日期位')
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f)]
    links,review,refs,h=transfers(versions,days)
    stats,key,sources=additions()
    check(stats==read(SRC/'转板核验.json')['stats']['classes'],'新增复核')
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(SRC/'转板核验.json'),
        proof=sha(RUN/'独立回放.json'),actions=h,master=refs,lookup=key,exchanges=sources,calendar=sha(CAL))
    binding=save_new(OUT/'范围.json',cfg)
    files={p:save_new(OUT/p,v) for p,v in [('转场原始位置.json',links),('首日边界.json',review)]}
    compare=Counter()
    for row in review:
        for k in ('stocks','daily','funds'):
            def start(label):
                entry=row['versions'][label]['series'][k][1]
                return entry[1] if entry else None
            old,new=start('base'),start('snapshot')
            compare[k+('_SAME' if old==new else '_DIFF')]+=1
            compare[k+('_NA' if not new else '_LATE' if new>row['date'] else '_PRIOR_OR_SAME')]+=1
    result=dict(binding=binding,refs=files,starts=dict(compare),pairs=len(links),leading=len(review),adds=stats,eligible=False)
    file=OUT/'独立核验.json'
    print(file,save_new(file,result),result['starts'],len(review),stats)
if __name__=='__main__':
    with external_output_lock(M/'转板独立核验.lock'):run()
