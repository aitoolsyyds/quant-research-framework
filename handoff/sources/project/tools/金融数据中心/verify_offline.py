"""Offline second pass. Compare all original field values and multiplicities."""
from center import O, V, sha, check, read, guard
from governance import RULE, PLAN, SNAP, QUEUE, bind
from evidence import acquisition, save_new, commit
from offline_rebuild import RECOVERY, revision, assert_offline, HIDDEN
from normalize import connect
from pathlib import Path
import csv

def diff(db, left, right):
    return db.execute(f'select count(*) from (select * from {left} except all select * from {right})').fetchall()[0][0]

def probe(db):
    db.execute("create temp table a as select * from (values ('1'), ('1'), (''), (NULL))")
    db.execute("create temp table b as select * from (values ('1'), ('2'), (''), (''))")
    check(diff(db,'a','b')==diff(db,'b','a')==2 and diff(db,'a','a')==0,'multiset regression')

def compare(db,table,fields,old,new):
    for alias,p in (('original',old),('rebuilt',new)):
        view=db.read_parquet(str(p),hive_partitioning=False)
        check(view.columns==fields and all(str(t)=='VARCHAR' for t in view.types),table+' schema')
        view.create_view(alias,replace=True)
    missing=diff(db,'original','rebuilt')
    extra=diff(db,'rebuilt','original')
    if 'date' in fields:
        times=""",min(try_cast("date" as date))::varchar,max(try_cast("date" as date))::varchar,
                    countif(try_cast("date" as date) is null)"""
    else: times=',null,null,null'
    a,b,c,e=db.execute('select count(*)'+times+' from rebuilt').fetchall()[0]
    check(not missing and not extra,'nonidentical data '+table+' '+str((missing,extra)))
    return dict(rows=a,first=b,last=c,invalid_dates=e,reference_only=missing,recovered_only=extra)

def verify():
    guard(RECOVERY,16<<30)
    assert_offline()
    proof=acquisition()
    plan=read(PLAN)
    check(plan['binding']==bind() and sha(QUEUE)==plan['artifacts'][QUEUE.name],'version drift')
    inv=read(SNAP)
    base=RECOVERY/revision()
    source=base/'重建清单.json'
    run=read(source)
    check(run['program']==sha(Path(__file__).with_name('offline_rebuild.py')) and run['snapshot']==V and
          run['plan']==sha(PLAN) and run['unreadable']==HIDDEN and run['network']=='DENIED' and
          set(run['tables'])==set(inv),'incomplete offline build')
    with QUEUE.open(encoding='utf-8-sig') as f:
        targets=[x for x in csv.DictReader(f) if x['parent']=='Q01']
    registry={v['input']:v for v in targets}
    check(len(registry)==len(targets)==plan['partitions'],'partition registry')
    result=base/('核对-'+sha(Path(__file__))[:16])
    result.mkdir(exist_ok=True)
    files={}
    total=0
    with connect() as db:
        probe(db)
        for table in sorted(inv,key=lambda t:proof['tables'][t]['bytes']):
            guard(result,12<<30)
            expected=proof['tables'][table]
            original_manifest=O/'02_标准化数据'/table/V/'manifest.json'
            offline_manifest=base/table/'rebuild.json'
            check(sha(original_manifest)==expected['manifest'] and sha(offline_manifest)==run['tables'][table],table+' manifest')
            meta=read(original_manifest)
            rebuilt=read(offline_manifest)
            check(sha(Path(inv[table]['path']))==expected['sha256']==rebuilt['binding']['archive']==meta['sha256'],'raw archive')
            check(inv[table]['fields']==meta['fields']==rebuilt['binding']['fields'],'schema agreement')
            keys={('ALL' if len(meta['files'])==1 else Path(p).parent.name):Path(p) for p in meta['files']}
            check(len(keys)==len(meta['files']) and set(keys)==set(rebuilt['parts']),table+' partition key mismatch')
            table_rows=0
            for key,p in sorted(keys.items()):
                task=registry.pop(str(p))
                restored=rebuilt['parts'][key]
                q=base/table/restored['file']
                check(q.resolve().is_relative_to(base/table) and p.resolve().is_relative_to(original_manifest.parent),'path drift')
                check(sha(p)==task['expected_sha256']==meta['files'][str(p)] and sha(q)==restored['sha256'],'partition drift')
                link=dict(program=sha(Path(__file__)),build=sha(source),unit=task['id'],reference=sha(original_manifest),
                          original=task['expected_sha256'],recovered=restored['sha256'],name=key)
                out=result/(table+'-'+key+'.json')
                if not out.exists():
                    metrics=compare(db,table,meta['fields'],p,q)
                    check(sha(p)==link['original'] and sha(q)==link['recovered'],'input changed during compare')
                    save_new(out,dict(binding=link,metrics=metrics))
                part=read(out)
                stats=part['metrics']
                check(part['binding']==link and stats['reference_only']==stats['recovered_only']==0 and
                      stats['rows']==restored['rows'],'inconsistent partition check')
                if key.startswith('year='):
                    check(stats['invalid_dates']==0 and stats['first'][:4]==stats['last'][:4]==key[5:],'wrong year')
                files[out.name]=sha(out)
                table_rows+=stats['rows']
            check(table_rows==expected['rows']==meta['rows']==meta['unique_rows'],'table row count')
            print(table,table_rows,len(keys),'partitions verified',flush=True)
            total+=table_rows
    assert_offline()
    check(not registry and total==proof['total_rows'] and len(files)==plan['partitions'] and
          all(sha(result/name)==h for name,h in files.items()),'missing partitions')
    receipt=result/'离线数据比对.json'
    save_new(receipt,dict(plan=sha(PLAN),snapshot=V,version=RULE,states={'A09':'PARTIAL'},build=sha(source),
        program=sha(Path(__file__)),rows=total,files=files,source_only=0,recovered_only=0,network='DENIED',
        pending=['历史身份、查询索引、质量、更正与版本切换另验','恢复在同一物理盘，不证明独立灾难恢复或许可']))
    commit({'A09':('PARTIAL',receipt)})
    print('A09 PARTIAL',total,len(files),receipt)
if __name__=='__main__':verify()
