"""Extend the original SEC index to all previously unindexed candidate AR flow accessions."""
from pathlib import Path
from collections import Counter,defaultdict
from concurrent.futures import ProcessPoolExecutor
import json,hashlib,zipfile
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from filing_flow_replay import PROOF as PRIOR,FREEZE,REPORT as FIRST,POLICY as BASE
from filing_period_index import source,produce,FLOW,BAL,SCRIPT as BUILD
SCRIPT=Path(__file__)
OUT=WORK/'补充未入选原报定位'/sha(SCRIPT)[:16]
SCOPE=OUT/'补充范围.json'
SUMMARY=OUT/'补充定位.json'
POLICY=dict(BASE,目标='解除先前资产负债表可定位才进入索引的限制，补查所有已知原始季度和年度申报号。',
 范围='按原范围与资产负债表入选集作差。无候选申报号继续缺证。已入选申报保留原标签及原隔离。补充定位不替换旧版。',
 判断规则='仅查同一注册号下冻结的候选申报。不猜测缺失主体，保留成员缺失、身份缺失、无标签与实际命中。恢复按分区和程序哈希校验。',
 独立验收='按原始键重建差集，遍历实际 SEC 成员和原始标签数组并对账。区分命中申报、定位和金额比较。')
def freeze():
    check(sha(PRIOR)=='66880f530a6ab123e6805e28800a64f741e15000e669812c5eb5994e198d211c' and
        read(PRIOR)['source']==sha(FIRST) and read(FIRST)['source']==sha(FREEZE) and
        sha(BUILD)=='7bc3b489dc3543e5555a0c91d9f1e9fcd1f41fadcfb04397ac808d74fa3e383b'
        and sha(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','原件')
    cfg=read(FREEZE);files=read(FIRST)['files']
    check(all(sha(Path(k))==v for f in (files,cfg['mapped']) for k,v in f.items()),'分区')
    with connect() as db:
        db.read_parquet(list(files),hive_partitioning=False).create_view('ar')
        db.read_parquet(list(cfg['mapped']),hive_partitioning=False).create_view('m')
        records=db.execute("""with pre as (select distinct cik,possible_id acc from m where num_line is not null)
            select cik,acc,count(*),countif(status='NO_LOCATOR') from ar anti join pre using(cik,acc)
            where ar.acc is not null group by 1,2 order by 1,2""").fetchall()
    targets=defaultdict(list)
    for c,k,n,m in records:
        check(n==m and n>0,'重复原报')
        targets[c].append(k)
    check(len(records)==342259 and sum(v[2] for v in records)==1293024 and len(targets)==15477,'缺口')
    with zipfile.ZipFile(source) as z:
        cid='0001790169';name='CIK'+cid+'.json'
        check('cik' not in json.loads(z.read(name)) and z.getinfo(name).CRC==2189348802,'已知主体')
        missing=sorted(c for c in targets if 'CIK'+c+'.json' not in z.NameToInfo)
        check(len(missing)==6773,'缺成员')
    excluded={cid:targets.pop(cid)}
    groups={str(i).zfill(2):{} for i in range(16)}
    for c,v in targets.items():groups[str(int(c)%16).zfill(2)][c]=v
    return dict(program=sha(SCRIPT),producer=sha(BUILD),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
       source=sha(PRIOR),archive=sha(source),excluded=excluded,missing=missing,tags=BAL+FLOW,
       denominator=[len(records),sum(v[2] for v in records)],signature=hashlib.sha256(json.dumps(records).encode()).hexdigest(),eligible=False),groups
def work(arg):
    i,part,key=arg
    guard(OUT,6<<30)
    targets={k:set(v) for k,v in part.items()}
    with connect() as db,zipfile.ZipFile(source) as z:
        rec=produce(db,z,OUT/i,sorted(targets),targets,key)
    return i,rec['rows'],sha(OUT/i/'回读.json')
def run():
    guard(OUT,7<<30)
    cfg,groups=freeze()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(SCOPE,cfg);parts={};totals=Counter()
    args=[(i,g,key) for i,g in groups.items()]
    with ProcessPoolExecutor(max_workers=3) as pool:
        for i,n,h in pool.map(work,args):
            p=OUT/i/'回读.json';v=read(p)
            check(sha(p)==h and sha(p.with_name('定位.parquet'))==v['file'] and v['binding']==key,'回读')
            parts[str(p)]=h
            totals['rows']+=n
            for c,x in v['members'].items():
                totals['missing' if x is None else 'hit' if x[2] else 'no_tags']+=1
                if x:totals['accessions']+=x[2]
            print(i,n,flush=True)
    check(len(parts)==16 and totals['missing']==6773 and totals['hit']+totals['no_tags']==8703,'主体数')
    summary=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=key,totals=dict(totals),parts=parts,eligible=False)
    print(save_new(SUMMARY,summary),totals)
    check(read(SUMMARY)==summary,'补充回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
