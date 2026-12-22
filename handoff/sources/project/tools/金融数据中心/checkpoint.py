from center import M,O,V,ROOT,guard,read,write,sha,now,external_output_lock,status
from quality import Q
from pathlib import Path
import sqlite3,shutil,json
def record():
    guard()
    inv=read(M/'冻结任务.json')
    tasks={}
    manifests={}
    for t,i in inv.items():
        p=O/'02_标准化数据'/t/V/'manifest.json'
        if not p.exists():continue
        m=read(p)
        r=Q/(t+'.json')
        if r.exists():
            audit=read(r)
            if audit['manifest']==sha(p):
                for k in audit['checks']:tasks.setdefault(k,[]).append(str(r))
        verify=Q/(t+'_transport.json')
        exact=verify.exists() and read(verify)['manifest']==sha(p) and read(verify)['exact']
        if exact:tasks.setdefault('Q22',[]).append(str(verify))
        tasks.setdefault('Q02',[]).append(str(p))
        manifests[t]=dict(rows=m['rows'],fields=len(m['fields']),primary_key=m['primary_key'],date_range=[m.get('first'),m.get('last')],symbols=m.get('symbols'),version=V,source=m['endpoint'],modified=m['modified'],hash=m['sha256'],transport=exact,quality='REVIEW')
    tasks['Q01']=[str(M/'全量下载回读.json')]
    for proof in sorted(Q.glob('Q[0-9][0-9]*.json')):
        if proof.name in ('Q08_stocks.json','Q08_funds.json'):
            revised=Q/proof.name.replace('Q08_', 'Q08_replay_')
            if revised.exists():
                report=read(revised)
                prices=Q/(proof.stem[4:]+'_split_replay.parquet')
                if report['catalog']==read(O/'05_检索与数据接口/候选目录.json')['sha256'] and prices.exists() and report['inputs']['sha256']==sha(prices):continue
        if read(proof).get('catalog')==read(O/'05_检索与数据接口/候选目录.json')['sha256']:
            tasks.setdefault(proof.name[:3],[]).append(str(proof))
    for k in ('Q10','Q11','Q21'):
        tasks.setdefault(k,[]).append(str(Q/'候选更正复查.json'))
    stamp=now()
    with sqlite3.connect(M/'tasks.sqlite3') as db:
        for k,ev in tasks.items():
            db.execute("update jobs set state='PARTIAL',evidence=? where id=? and state in ('PARTIAL','PENDING')",(json.dumps(dict(time=stamp,files=ev),ensure_ascii=False),k))
        status(db)
    write(M/'当前执行状态.json',dict(at=stamp,tables=manifests,rows=sum(x['rows'] for x in manifests.values()),published=False,zip_readback=read(M/'全量下载回读.json')['count'],issues=['历史身份和信息可用时点未全验','独立行情证据有缺口，差异不能直接定错','旧版财报44行待核修订和派生值，CNTM残差待核','历史版本差异待按永久身份解释','未取得研究用途资格，未发布或备份']))
    code=Path(__file__).resolve().parent
    files=[p for p in code.iterdir() if p.is_file()]
    import hashlib
    rev=hashlib.sha256(''.join(p.name+sha(p) for p in sorted(files)).encode()).hexdigest()
    archive=O/'06_版本与恢复/程序存档'/rev
    guard(archive)
    archive.mkdir(exist_ok=True,parents=True)
    for p in files:
        dst=archive/p.name
        if not dst.exists():shutil.copy2(p,dst)
        if sha(dst)!=sha(p):raise ValueError(p.name)
    write(M/'程序存档.json',dict(at=stamp,path=str(archive),files={p.name:sha(p) for p in files}))
    print(stamp,len(manifests),sum(v['transport'] for v in manifests.values()))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'中心.lock'):record()
