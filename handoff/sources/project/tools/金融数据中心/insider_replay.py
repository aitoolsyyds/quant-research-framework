"""Independent TSV decoding and multiset comparison for the six indexed SEC tables."""
from collections import Counter
import csv
import io
from pathlib import Path
import zipfile

from center import M, check, external_output_lock, guard, read, sha
from evidence import save_new
from insider_index import INDEX, LAYOUT, binding, read_index
from insider_sources import ROOT, proof
from normalize import connect

PROGRAM = Path(__file__)
REPLAY = INDEX/'原表独立复读'/sha(PROGRAM)[:16]

def rows(stream):
    return csv.reader(io.TextIOWrapper(stream, encoding='utf-8-sig', newline=''),
                      delimiter='\t', doublequote=True, strict=True)

def regression():
    check(list(rows(io.BytesIO(b'1\t"Unit (""DSU"")"\t\t0\r\n')))==
          [['1','Unit ("DSU")','','0']], 'SEC quote/blank/zero')
    check(list(rows(io.BytesIO(b'"a\tb"\t"c"\n')))==[['a\tb','c']], 'embedded tab')
    try:
        list(rows(io.BytesIO(b'1\t"incomplete\n')))
    except csv.Error:
        return 3
    raise ValueError('unterminated quote accepted')

def compare(db,z,table,info,path):
    columns=['ACCESSION_NUMBER',*LAYOUT[table].split()]
    counter=Counter()
    quoted=0
    with z.open(info['member']) as f:
        decoded=rows(f)
        header=next(decoded)
        offsets=[header.index(k) for k in columns]
        width=len(header)
        for row in decoded:
            if len(row)!=width:
                raise ValueError(f'{table} width mismatch at physical line {decoded.line_num}')
            values=tuple(row[i] for i in offsets)
            counter[values]+=1
            quoted+=int('"' in ''.join(values))
    check(counter.total()==info['rows'],'row total '+table)
    cursor=db.execute('select * from read_parquet(?,hive_partitioning=false)',[str(path)])
    check([item[0] for item in cursor.description]==columns,'column order '+table)
    count=0
    while batch:=cursor.fetchmany(8192):
        for values in batch:
            if counter[values]==0:
                raise ValueError('unknown or duplicated SEC row '+table+' '+values[0])
            counter[values]-=1
        count+=len(batch)
    check(count==info['rows'] and not any(counter.values()),'SEC omitted rows '+table)
    return dict(rows=count,embedded_quotes=quoted,mismatches=0)

def run():
    guard(REPLAY,2<<30)
    REPLAY.mkdir(parents=True,exist_ok=True)
    config=binding()
    check(read(INDEX/'规则与范围.json')==config,'program or input drift')
    policy=sha(INDEX/'规则与范围.json')
    checksum=sha(PROGRAM)
    tests=regression()
    catalog={}
    with connect() as db:
        for q,url in sorted(config['quarters'].items(),reverse=True):
            if not (INDEX/q).exists():
                continue
            path=ROOT/(q+'.zip')
            original=proof(path,url)
            index=read_index(q,policy,original['sha256'])
            cfg=dict(program=checksum,tests=tests,policy=policy,quarter=q,source=original['sha256'],
                     manifest=sha(INDEX/q/'manifest.json'))
            target=REPLAY/(q+'.json')
            if not target.exists():
                with zipfile.ZipFile(path) as z:
                    checks={t:compare(db,z,t,v,INDEX/q/(t+'.parquet')) for t,v in index['tables'].items()}
                check(sha(PROGRAM)==checksum and sha(path)==original['sha256'],'input drift')
                save_new(target,dict(binding=cfg,tables=checks))
                print(q,sum(v['rows'] for v in checks.values()),flush=True)
            check(read(target)['binding']==cfg,'independent replay binding')
            catalog[q]=sha(target)
    print('replayed',len(catalog),'of',len(config['quarters']))
    if set(catalog)==set(config['quarters']):
        save_new(REPLAY/'独立复读清单.json',dict(policy=policy,program=checksum,quarters=catalog))

if __name__=='__main__':
    with external_output_lock(M/'内部人原件逐行复核.lock'):
        run()
