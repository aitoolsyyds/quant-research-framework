"""Separate readback of source metadata and partition registry, never promotes quality."""
from center import M,O,P,V,guard,check,read,write,now,sha,external_output_lock
from normalize import connect
from pathlib import Path
import csv,json,sqlite3,re

def verify():
    guard()
    root=M/'quality-v2.1-r1'
    plan=read(root/'版本清单.json')
    binding=plan['binding']
    check(binding['manual']==sha(P)==sha(M/'八阶段实施计划.md') and sha(P) in Path('AGENTS.md').read_text(),'manual')
    check(binding['version']==root.name and binding['snapshot']==V and binding['plan']=='V2.1','names')
    check(binding['inventory']==sha(M/'冻结任务.json') and sha(P.with_name('governance.py'))==binding['scheduler'],'version')
    for name,h in plan['artifacts'].items():check(sha(root/name)==h,name)
    config=read(root/'核验规则.json')['rules']
    check(all(len(config[f'Q{i:02}']['template'])==16 for i in range(1,23)),'template shape')
    entries=read(M/'冻结任务.json')
    fields=read(root/'字段字典.json')
    bykey={(v['table'],v['field']):v for v in fields}
    check(len(bykey)==len(fields) and set(bykey)=={(t,k) for t,d in entries.items() for k in d['fields']},'dictionary gap')
    with (root/'核验子任务表.csv').open(encoding='utf-8-sig') as f: tasks=list(csv.DictReader(f))
    with sqlite3.connect((M/'tasks.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        check(db.execute('pragma integrity_check').fetchall()==[('ok',)],'integrity')
        check(db.execute('select binding from governance where version=?',(root.name,)).fetchone()==(json.dumps(plan,sort_keys=True),),'SQL binding')
        units={k:json.loads(v) for k,v in db.execute('select id,spec from work_units where version=?',(root.name,))}
        check(len(units)==len(tasks)+19 and all(units.get(item['id'])==item for item in tasks),'SQL queue')
        check(all(units.get(k)==v for k,v in config.items() if k[0]!='Q'),'work units')
    catalog=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(catalog['path']))==binding['catalog_db'] and sha(O/'05_检索与数据接口/候选目录.json')==binding['catalog'],'catalog')
    expected=set()
    total=0
    files=0
    with connect() as db:
        db.execute(f"""attach '{catalog['path']}' as verify_src (read_only)""")
        cols=db.execute("select * from verify_src.candidate.descriptions")
        keys=[c[0] for c in cols.description if not c[0].startswith('_')]
        observed=set()
        for row in cols.fetchall():
            d=dict(zip(keys,row))
            key=d['table'],d['indicator']
            if key in bykey:
                check(key not in observed and d==bykey[key]['source'],'field evidence')
                observed.add(key)
        check(observed==set(bykey),'field coverage')
        for t,item in entries.items():
            guard()
            path=O/'02_标准化数据'/t/V/'manifest.json'
            check(sha(path)==catalog['manifests'][t],t)
            meta=read(path)
            check(sha(Path(item['path']))==meta['sha256'],t+' original')
            for file,h in meta['files'].items():
                check(sha(Path(file))==h,file)
                files+=1
                for code,d in config.items():
                    if code[0]=='Q' and t in d['template']['范围']:expected.add((code,t,file,h))
            n=db.execute('select count(*) from read_parquet(?,hive_partitioning=false)',[list(meta['files'])]).fetchone()[0]
            check(n==meta['unique_rows']==meta['rows'],t+' count')
            total+=n
    check(len(expected)==len(tasks) and expected=={(r['parent'],r['dataset'],r['input'],r['expected_sha256']) for r in tasks},'coverage')
    check(len(fields)==plan['fields'] and len(tasks)==plan['subtasks'] and files==plan['partitions'],'totals')
    result=dict(at=now(),plan_sha=sha(root/'版本清单.json'),fields=len(fields),rows=total,partitions=files,subtasks=len(tasks),originals=len(entries),
        scope='Source registration and content hashes only. Not independent market validation or publication.')
    write(root/'来源核对.json',result)
    check(read(root/'来源核对.json')==result,'receipt')
    print(result)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'中心.lock'):verify()
