"""Read-only handoff check for the verified artifacts of this quotation audit."""
import csv
import json
import sqlite3
from collections import Counter
from decimal import Decimal
from pathlib import Path

from center import V, M, O, guard, check, sha, read
from governance import WORK, RULE, PLAN, DB, QUEUE, QDIR
from evidence import acquisition
from normalize import connect


def registry():
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue binding')
    with QUEUE.open(encoding='utf-8-sig') as f:
        queue = {r['id']:r for r in csv.DictReader(f)}
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and
              not db.execute('pragma foreign_key_check').fetchall(),'database integrity')
        tasks = db.execute('select id,state,spec,evidence from work_units where version=? order by id',(RULE,)).fetchall()
        registered = set(db.execute('select kind,path,digest from evidence_files where version=?',(RULE,)).fetchall())
    check(queue=={i:json.loads(s) for i,_,s,_ in tasks if i.startswith('Q')},'task scope')
    artifacts = {path:digest for _,path,digest in registered}
    check(all(sha(Path(p))==digest for _,p,digest in registered),'registered digest')
    receipts = {}
    count = 0
    for i,state,_,payload in tasks:
        if not payload:
            check(state not in ('PARTIAL','VERIFIED'),'missing proof '+i)
            continue
        ptr=json.loads(payload)
        path=ptr['path']
        group='A01-A04' if i in ('A01','A02','A03','A04') else i
        check((group,path,ptr['sha256']) in registered,'unlinked proof '+i)
        if path not in receipts:
            receipts[path]=read(Path(path))
        p=receipts[path]
        if 'states' in p:
            check(p['version']==RULE and p['snapshot']==V and p['plan']==sha(PLAN) and p['states'][i]==state,'status mismatch '+i)
        count+=1
    arch=read(M/'程序存档.json')
    bundle=Path(arch['manifest'])
    check(sha(bundle)==arch['digest'] and sha(bundle.parent/'程序恢复.json')==arch['probe'],'bundle evidence')
    current={p.name for p in Path(__file__).parent.iterdir() if p.suffix in ('.py','.md') or p.name=='运行'}
    check(current==set(arch['files']),'program inventory changed; archive and recheck')
    for name,h in arch['files'].items():
        check(sha(Path(arch['path'])/name)==sha(Path(__file__).with_name(name))==h,'program drift '+name)
    return dict(proofs=artifacts,linked=count,queue=dict(Counter(s for i,s,_,_ in tasks if i.startswith('Q'))),
                bundle=arch['digest'],programs=len(arch['files'])),receipts


def verify():
    guard()
    proof=acquisition()['tables']
    inventory,all_docs=registry()
    names={'键级行情复核.json','行情交叉范围.json','独立交叉复核.json','拆股基准核对.json','事件日期覆盖.json'}
    paths={Path(p):data for p,data in all_docs.items() if Path(p).name in names}
    check(len(paths)==6,'expected quote receipts')
    receipts={}
    for p,data in paths.items():
        cfg=p.parent/'规则与范围.json'
        check(sha(cfg)==data['binding'],'policy '+p.name)
        conf=read(cfg)
        check(len(conf['rule'])==16,'incomplete policy')
        if p.name=='键级行情复核.json':
            name=conf['table']
            original=Path(conf['raw_path'])
            check(sha(original)==conf['raw'] and read(original)['source']==proof[name]['sha256'],'raw path')
            for y,h in data['byyear'].items():
                year=p.parent/(y+'.json')
                record=read(year)
                check(sha(year)==h and record['binding']==data['binding'] and
                      sha(original.parent/(y+'.parquet'))==record['raw'] and record['prior_diff']==record['difference']==0,'numerical check')
        else:
            name=p.name
        receipts[name]=(p,data)
    cross_path,cross=receipts['行情交叉范围.json']
    independently_path,independent=receipts['独立交叉复核.json']
    counts={}
    with connect() as db:
        for t in ('stocks','funds'):
            parts=[]
            for filename,digest in cross['partitions'].items():
                if not filename.startswith(t+'-'):
                    continue
                p=cross_path.parent/filename
                part=read(p)
                check(sha(p)==digest and sha(Path(part['file']))==part['sha256'] and part['binding']==cross['binding'],'cross partition')
                if 'continued_from' in part:
                    check(sha(Path(part['continued_from']))==part['source_digest'],'resumed work')
                parts.append(part['file'])
            db.read_parquet(parts,hive_partitioning=False).create_view('qa',replace=True)
            rows,matched,invalid,over,threshold,zero,zero_changed,unknown=db.sql("""select count(*),
                 count(*) filter(split_state<>'ABSENT'),count(*) filter(split_state='BAD_REFERENCE'),
                 count(*) filter(split_state='OVER_ONE_PERCENT'),count(*) filter(legacy_screen<>decimal_screen),
                 count(*) filter(primary_zero), count(*) filter(zero_moving), count(*) filter(legacy_screen is null)
                 from qa""").fetchall()[0]
            raw=receipts[t][1]['totals']
            replay=independent['results'][t]
            p=independently_path.parent/(t+'.json')
            check(sha(p)==replay['sha256'] and read(p)['difference']==0,'independent comparison')
            check((rows,matched,invalid,over,threshold,zero,zero_changed,unknown)==(
                proof[t]['rows'],replay['matched']['total'],replay['matched'].get('BAD_REFERENCE',0),
                replay['matched']['OVER_ONE_PERCENT'],replay['false_positive'],raw['zero_volume'],raw['zero_moving'],0),'coverage '+t)
            delta=read(p)['boundary_delta']
            check(len(delta)==threshold and all(100*abs(Decimal(a)-Decimal(b))==Decimal(b) for _,_,a,b in delta),'1% boundary')
            keys=db.sql('select ticker,date from qa where legacy_screen<>decimal_screen order by 1,2').fetchall()
            check(keys==[(x[0],x[1]) for x in delta],'boundary key mismatch')
            counts[t]=dict(partitions=len(parts),rows=rows,matched=matched,invalid_reference=invalid,
                  exact=cross['groups'][t]['split_state']['EXACT'],over_one_percent=over,threshold_false_positive=threshold,
                  zero_volume=zero,zero_moving=zero_changed,not_matched=rows-matched)
    kroot=WORK/'行情参照/Kibot-19fd7479ec3c7f02'
    kindex=read(kroot/'核对索引.json')
    check(sha(kroot/'规则与范围.json')==kindex['binding'],'Kibot policy')
    kb={}
    for mode,h in kindex['receipts'].items():
        p=kroot/(mode+'.json')
        data=read(p)
        check(sha(p)==h and sha(Path(data['file']))==data['sha256'],'Kibot index')
        kb[mode]=data['counts']
    p,splits=receipts['拆股基准核对.json']
    check(all(sha(p.parent/(t+'.json'))==r['sha256'] for t,r in splits['tables'].items()),'split proof')
    for evidence in read(p.parent/'规则与范围.json')['controls'].values():
        for doc in evidence['documents']:
            path=O/'01_原始数据源/SEC/原始申报文件'/doc['url'].split('/Archives/edgar/data/')[1]
            check(sha(path)==doc['sha256'],'SEC source')
    p,events=receipts['事件日期覆盖.json']
    check(sha(p.parent/'逐事件范围.json')==events['events'] and sha(p.parent/'假设对照.json')==events['experiment'],'event evidence')
    n=Counter((r['action'],r['status']) for r in read(p.parent/'逐事件范围.json'))
    check(n=={(action,status):number for action,status,number in events['counts']} and
          n['split','QUOTED']==splits['same_day'] and n['split','BEFORE_QUOTES']+n['split','AFTER_QUOTES']==splits['unmatched'],'events')
    trials=read(p.parent/'假设对照.json')['comparison']
    result=Counter(x[5] for x in trials if x[0]=='stocks' and x[4]=='NO_RELATIVE_STEP')
    check(len(trials)==events['tested'] and sum(result.values())==sum(n for a,b,n in splits['tables']['stocks']['counts']
          if a=='SPLIT_STEP' and b=='NO_RELATIVE_STEP'),'trial scope')
    usage=QDIR/'Q21_usage.json'
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(Path(__file__)),registry=inventory,market=counts,
                references=kb,events=events['counts'],same_day_adr_and_split=events['combined_adr'],trial=dict(result),
                historical_usage=dict(path=str(usage),sha256=sha(usage),release={n:v['release'] for n,v in read(usage)['purposes'].items()}),
                warnings=['本回执复核数值、身份线索与覆盖，不授予任何正式资格。','历史用途回执只反映其绑定版本。当前正式入口及资格必须另行查验。'])


if __name__=='__main__':
    result=verify()
    print(json.dumps({**result,'registry':{**result['registry'],'proofs':len(result['registry']['proofs'])}},ensure_ascii=False))
