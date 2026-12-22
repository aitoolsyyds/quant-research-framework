"""Reconcile the four actual Nasdaq directory captures without carrying a pool across missing days."""
from collections import Counter,defaultdict
import csv
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
from center import ROOT,M,check,guard,sha,read,write,external_output_lock
from trial_v32 import TARGET,task_check,record,bind,clock,csvfile
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from watch_actions_dec16 import records

EXERCISE=ROOT/'因子研究与量化选股/长线MVP月度候选/产物/2026-12-11-资格来源演练'
PUBLIC=ROOT/'05_数据与运行支撑/项目地图/同步记录/2026-12-10_V1.2_首轮普通股模拟预检/nasdaq_目录_131040_698274.json'


def directory(path,received):
    with path.open(encoding='utf-8-sig') as f:
        data=list(csv.DictReader(f,delimiter='|'))
    footer=data.pop()
    stamp=datetime.strptime(footer['Symbol'],'File Creation Time: %m%d%Y%H:%M').replace(tzinfo=ZoneInfo('America/New_York'))
    check(stamp<=clock(received) and len(data)==len({r['Symbol'] for r in data}),'directory')
    return {r['Symbol']:r['Security Name'] for r in data},stamp.isoformat()


def run():
    task_check()
    pins={}
    _,early,old_files,before=frame('long',pins)
    folder,latest,files,after=frame('short',pins)
    bind(PUBLIC,'b71eaad09f36ca794ad1b174be7df0591a0c87ec9f6a86b58b07e5bd4a5169ca',pins)
    pub=read(PUBLIC)
    pubfile=PUBLIC.parent/pub['snapshot']
    bind(pubfile,pub['sha256'],pins)
    receipt=EXERCISE/'RECEIPT.json'
    bind(receipt,'c4442a6ebfa4aa12cb3e9505ff15afb185c3b1511d521d1b6ff2f48826b543f2',pins)
    meta=read(receipt)
    check(not meta['proof']['outcomes_read'],'outcomes')
    for r in meta['files']:
        bind(EXERCISE/r['file'],r['sha256'],pins)
        check(clock(r['requested_at_utc'])<=clock(r['received_at_utc']),'capture')
    mix=EXERCISE/'资格逐股依据.csv'
    bind(mix,meta['evidence_sha256'],pins)
    candidates=rows(mix)
    check(Counter(r['decision'] for r in candidates)==meta['proof']['decisions'],'census')
    middle={r['symbol']:r for r in candidates if r['decision']=='ELIGIBLE_OBSERVED'}
    dirs=[]
    clocks=[]
    for p,ts,dt in [(old_files['nasdaqlisted.txt'],early['received']['directory'],early['directory']),
        (pubfile,pub['received_utc'],pub['file_created_ny']),
        (EXERCISE/'nasdaqlisted.txt',meta['files'][0]['received_at_utc'],meta['proof']['directory_created_at']),
        (files['nasdaqlisted.txt'],latest['received']['directory'],latest['directory'])]:
        if str(p) not in pins:
            doc=early if not dirs else latest
            bind(p,doc['pins'][str(p)],pins)
        directory_map,created=directory(p,ts)
        check(created==dt and (not clocks or clock(clocks[-1]['received'])<clock(ts)),'clock drift')
        clocks.append(dict(created=created,received=ts,count=len(directory_map)))
        dirs.append(directory_map)
    def unit(name):
        return name.rpartition(' - ')[-1].strip().casefold() in {'unit','units'}
    def pool(src,n):
        check(all(t in dirs[n] and dirs[n][t]==r['directory_name'] for t,r in src.items()),'directory join')
        result={r['security_id']:t for t,r in src.items()}
        check(len(result)==len(src) and all(result),'identity')
        return result
    start,legacy,end=pool(before,0),pool(middle,2),pool(after,3)
    held={s:t for s,t in legacy.items() if unit(dirs[2][t])}
    check(not any(unit(dirs[n][t]) for n,src in [(0,before),(3,after)] for t in src),'unit in endpoint pool')
    current={s:t for s,t in legacy.items() if s not in held}
    actions=defaultdict(list)
    for r in records(files['actions.zip']):
        if clocks[0]['created'][:10]<r['date']<=latest['signal'] and r['action']=='tickerchangefrom':
            actions[r['ticker'],r['contraticker']].append(r['date'])
    board={k:{r['永久ID']:r for r in rows(folder/(k+'.csv'))} for k in latest['boards']}
    check(all(b.keys()==end.keys() for b in board.values()),'rank coverage')
    headers=[c['created'][:10] for c in clocks]
    changes=[['永久ID','11月27日代码','12月11日旧口径代码','12月11日排除单位后','12月15日代码','变化类别','供应商换码日',
              *[h+'目录可见代码' for h in headers],'12月15日评分或缺口']]
    counts=Counter()
    for s in sorted(start.keys()|legacy.keys()|end.keys()):
        a,b,c=start.get(s),legacy.get(s),end.get(s)
        if a==b==c:
            continue
        group=('旧口径含单位' if s in held else '永久编号相同且换码' if a and c and a!=c
               else '离开初筛池' if not c else '进入初筛池' if not a else '中间时点差异')
        counts[group]+=1
        reason=''
        if c:
            data=[z[s] for z in board.values()]
            check(all(r['代码']==c for r in data),'board ticker')
            reason=' / '.join(dict.fromkeys(r['入榜依据或未评分原因'] for r in data))
            if s in held or a!=c:
                check(all(not r['名次'] and not r['百分位得分'] for r in data),'changed identity scored')
        dates=actions[c,a] if a and c else []
        if a and c and a!=c:
            check(len(dates)==1,'ticker event')
        seen=[' '.join(sorted(set((a,b,c)) & item.keys())) for item in dirs]
        changes.append([s,a,b,current.get(s),c,group,' '.join(dates),*seen,reason])
    transitions=[]
    for left,right in [(start,current),(current,end),(start,end)]:
        transitions.append(dict(prior=len(left),latest=len(right),entered=len(right.keys()-left.keys()),
            exited=len(left.keys()-right.keys()),changed=sum(left[k]!=right[k] for k in left.keys()&right.keys())))
    code=sha(Path(__file__))
    root=TARGET/('目录换池-'+code[:12])
    guard(root)
    with TemporaryDirectory(dir=TARGET) as tmp:
        temp=Path(tmp)/'report'
        temp.mkdir()
        csvfile(temp/'初筛变动.csv',changes)
        check(len(rows(temp/'初筛变动.csv'))==sum(counts.values()),'output rows')
        doc=dict(code=code,grade='C',formal=False,returns_read=False,inputs=pins,directories=clocks,
            exercise_observed=len(legacy),legacy_units=held,details=dict(counts),transitions=transitions,
            from_first_to_last_new_held=len(end.keys()-start.keys()),files={'初筛变动.csv':sha(temp/'初筛变动.csv')},
            scope='仅四次实际目录核对。12月9日仅作公开目录比对。12月11日演练逐股表另列单位。先对比11月27日至12月11日、12月11日至15日，再对比首尾。未推断连续日资格、上市退市日或代码连续性，原榜和历史记录不变。')
        write(temp/'目录核对.json',doc)
        if not root.exists():
            temp.rename(root)
        out=root/'目录核对.json'
        check(read(out)==doc and sha(root/'初筛变动.csv')==doc['files']['初筛变动.csv'],'readback')
        record('03',out)
        print(root,sha(out),held,counts,transitions)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

