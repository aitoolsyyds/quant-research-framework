"""Recheck the frozen acquisition and live access evidence without any download."""
from center import M,O,V,S,read,write,sha,guard,now,check,external_output_lock
from governance import WORK,RULE,DB,SNAP,PLAN,QDIR
from pathlib import Path
import zipfile,sqlite3,json,csv,io

def replay():
    guard(WORK)
    inv=read(SNAP)
    baseline=read(PLAN)
    check(sha(SNAP)==baseline['binding']['inventory'],'snapshot')
    latest=max((WORK/'授权盘点').glob('*/接口核对.json'))
    live=read(latest)
    check(live.get('completed') and live['frozen']==sha(SNAP),'probe incomplete')
    directory=S/'13_原始字段与接口定义/目录.json'
    old=read(directory)
    tables=set(inv)
    check(tables==set(live['catalog'])==set(live['tables'])==set(old['tables'])=={u['table'] for u in old['urls']},'table drift')
    check(len(tables)==len(old['urls'])==len(live['catalog'])==old['count'],'aliases')
    check(len({i['endpoint'] for i in inv.values()})==len(tables),'duplicate endpoint')
    down=read(M/'全量下载回读.json')
    files={r['table']:r for r in down['tables']}
    check(set(files)==tables and len(files)==len(down['tables'])==down['count'],'download inventory')
    seen={}
    for table,item in inv.items():
        guard(WORK)
        probe=live['tables'][table]
        check(probe['access'] in ('SIGNED_REDIRECT','DIRECT_ZIP') and probe['years']=='full' and probe['same_schema'] and probe['fields']==item['fields'],table+' access drift')
        path=Path(item['path'])
        manifest=O/'02_标准化数据'/table/V/'manifest.json'
        m=read(manifest)
        other=QDIR/(table+'_transport.json')
        audit=read(other)
        check(item['years']==m['years']=='full' and files[table]==read(path.with_suffix('.json')),table+' receipt')
        check(item['id']==m['task']==files[table]['task'] and item['endpoint']==files[table]['endpoint'],'request')
        check(sha(path)==m['sha256']==files[table]['sha256'] and path.stat().st_size==m['bytes']==files[table]['bytes'],table+' digest')
        with zipfile.ZipFile(path) as z:
            check(z.namelist()==[m['member']] and z.testzip() is None and z.getinfo(m['member']).CRC==m['crc'],table+' crc')
            with z.open(m['member']) as raw:
                check(next(csv.reader(io.TextIOWrapper(raw,encoding='utf-8-sig')))==item['fields'],table+' csv')
        check(audit['manifest']==sha(manifest) and audit['exact'] and audit['table']==table and
              audit['rows']==audit['normalized']==m['rows'] and audit['source_only']==audit['normalized_only']==0,'normalized content')
        seen[table]=dict(id=item['id'],rows=m['rows'],bytes=m['bytes'],manifest=sha(manifest),transport=sha(other),sha256=m['sha256'],access=probe['access'])
        print(table,m['rows'],flush=True)
    check(sum(r['bytes'] for r in seen.values())==down['size'],'bytes')
    receipt=latest.with_name('冻结快照复核.json')
    evidence=dict(probe=sha(latest),catalog=sha(directory),plan=sha(PLAN),snapshot=V,download=sha(M/'全量下载回读.json'),
        checked=live['completed'],total_rows=sum(r['rows'] for r in seen.values()),tables=seen,
        scope='A01-A04 frozen archive and endpoint probe only. No license, quality, historical coverage, release or newer snapshot approval.')
    if not receipt.exists():write(receipt,evidence)
    check(read(receipt)==evidence,'receipt drift')
    pointer=json.dumps(dict(path=str(receipt),sha256=sha(receipt)),ensure_ascii=False)
    with external_output_lock(M/'中心.lock'),sqlite3.connect(DB) as db:
        db.execute('begin immediate')
        check(max((WORK/'授权盘点').glob('*/接口核对.json'))==latest and sha(latest)==evidence['probe'],'probe changed')
        db.execute('insert or ignore into evidence_files values (?,?,?,?,?)',(RULE,'A01-A04',str(receipt),sha(receipt),now()))
        for k in ('A01','A02','A03','A04'):
            result=db.execute("update work_units set state='VERIFIED',evidence=? where version=? and id=? and (state='PENDING' or (state='VERIFIED' and evidence=?))",(pointer,RULE,k,pointer))
            check(result.rowcount==1,'previous evidence differs '+k)
        check(db.execute('select count(*) from work_units where version=? and evidence=?',(RULE,pointer)).fetchone()==(4,),'state')
    print(receipt,evidence['total_rows'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'接口盘点.lock'):replay()
