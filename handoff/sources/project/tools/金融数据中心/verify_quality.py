"""Recheck bytes, record coverage, audit evidence and quarantine without publication."""
from center import O,M,V,guard,check,read,write,now,sha,external_output_lock
from quality import Q
from normalize import connect,quote
from pathlib import Path
import sqlite3,json
def validate():
    guard(Q)
    plan=M/'冻结任务.json'
    inv=read(plan)
    catalog=O/'05_检索与数据接口/候选目录.json'
    ref=read(catalog)
    hashes={}
    def verify(p,expected):
        path=Path(p).resolve(strict=True)
        check(path.is_file() and path.is_relative_to(O.parent),'unexpected data path '+str(path))
        if path not in hashes:
            guard(Q)
            hashes[path]=sha(path)
        check(hashes[path]==expected,'hash mismatch '+str(path))
    verify(ref['path'],ref['sha256'])
    check(set(inv)==set(ref['manifests']) and inv,'inventory')
    report=dict(start=now(),catalog=ref['sha256'],plan=sha(plan),version=V,tables={},checks={},status='PARTIAL')
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        for name,i in inv.items():
            path=O/'02_标准化数据'/name/V/'manifest.json'
            h=ref['manifests'][name]
            verify(path,h)
            m=read(path)
            check(m['table']==name and m['version']==V and m['task']==i['id'] and m['fields']==i['fields'] and m['primary_key']==i['pk'],name+' schema')
            verify(i['path'],m['sha256'])
            for p,v in m['files'].items():verify(p,v)
            raw=Q/(name+'_transport.json')
            quality=Q/(name+'.json')
            a,r=read(raw),read(quality)
            check(a['manifest']==r['manifest']==h and a['table']==r['table']==name and a['exact'] and a['source_only']==a['normalized_only']==0,name+' transport')
            check(not any(m[k] for k in ('conflict_excess','empty_keys','duplicate_rows')),name+' key exceptions')
            for p,v in r['inputs'].items():verify(p,v)
            for p,v in r['outputs'].items():verify(p,v['sha256'])
            t='src.candidate.'+quote(name)
            fields=[x[0] for x in q('describe '+t).fetchall()]
            check(fields==m['fields']+['_quality','_snapshot'],name+' view drift')
            n,held=q(f"""select count(*),countif(_snapshot=? and _quality='UNVERIFIED') from {t}""",[V]).fetchone()
            check(n==held==m['rows']==m['unique_rows']==a['rows']==a['normalized']==r['checks']['Q19']['values'][0]['n'],name+' coverage')
            report['tables'][name]=dict(rows=n,held=held,manifest=h,transport=sha(raw),quality=sha(quality))
            print(name,n,flush=True)
        screen=read(Q/'Q08_price_basis.json')
        check(screen['catalog']==ref['sha256'],'basis drift')
        for table,details in screen['results'].items():
            for p,v in details['files'].items():verify(p,v)
            groups=Q/(table+'_basis_grouped.parquet')
            alerts=Q/(table+'_basis_alerts.parquet')
            counts=dict(q('select state,sum(n) from read_parquet(?) group by state',[str(groups)]).fetchall())
            check(counts==details['counts'] and sum(counts.values())==report['tables'][table]['rows'],'price screen')
            n,distinct_n=q('select count(*),count(distinct (ticker,date)) from read_parquet(?)',[str(alerts)]).fetchone()
            check(n==distinct_n==sum(counts.values())-counts['WITHIN_SCREEN'],'alert keys')
            report['tables'][table]['price_alerts']=n
    with sqlite3.connect((M/'tasks.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        for k,state,ev in db.execute('select id,state,evidence from jobs where phase=6 order by id'):
            paths=json.loads(ev).get('files',[])
            check(bool(paths),k+' missing evidence')
            report['checks'][k]=dict(state=state,evidence={p:sha(Path(p)) for p in paths})
    check(set(report['checks'])=={f'Q{i:02}' for i in range(1,23)},'quality tasks')
    check(read(catalog)==ref and sha(plan)==report['plan'],'drift')
    report.update(completed=now(),hashed_files=len(hashes),total_rows=sum(x['rows'] for x in report['tables'].values()),scope='Transport, audit file hashes, candidate coverage and HOLD only. No release authority.')
    out=M/'独立质量回读.json'
    write(out,report)
    check(read(out)==report,'readback')
    print(report['total_rows'],report['hashed_files'],report['status'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'核验.lock'):validate()
