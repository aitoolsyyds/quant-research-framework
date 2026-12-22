import csv, json, os, shutil, tempfile, zipfile
from pathlib import Path
import duckdb
from center import O,M,V,read,write,check,sha,guard,now,ROOT
from acquire import download

def connect():
    return duckdb.connect(config={'threads':4,'memory_limit':'4GB','temp_directory':str(ROOT/'.临时计算'/('db-'+str(os.getpid()))),'preserve_insertion_order':False})
def quote(c):return '"'+c.replace('"','""')+'"'
def verify_partition(meta):
    files=meta['files']
    check(files and all(sha(Path(p))==h for p,h in files.items()),'partition drift')
    with connect() as d:
        check(d.execute('select count(*) from read_parquet(?,hive_partitioning=false)',[list(files)]).fetchone()[0]==meta['unique_rows'],'readback')
def normalize(t,i):
    meta=download(t,i,True)
    p=Path(i['path'])
    root=O/'02_标准化数据'/t/V
    receipt=root/'manifest.json'
    guard(root)
    if receipt.exists():
        prev=read(receipt)
        check(prev['sha256']==meta['sha256'],'snapshot drift')
        verify_partition(prev)
        return prev
    guard(root,meta['expanded']*3)
    keys=i['pk']
    check(keys,'missing primary key')
    if 'PRIMARY KEY' not in i['schema']:
        ref=read(M/'冻结任务.json')['descriptions']
        download('descriptions',ref,True)
        import io
        with zipfile.ZipFile(ref['path']) as z,z.open(z.namelist()[0]) as f:
            fields=[r['indicator'] for r in csv.DictReader(io.TextIOWrapper(f)) if r['table']==t and r['isprimarykey']=='Y']
        check(set(keys)==set(fields),'dictionary keys')
        meta['key_source']='descriptions'
    root.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root.parent) as work,connect() as d:
        work=Path(work)
        csvpath=work/'input.csv'
        out=work/'data'
        out.mkdir()
        with zipfile.ZipFile(p) as z,z.open(meta['member']) as r,csvpath.open('xb') as w:
            shutil.copyfileobj(r,w,8<<20)
        cols=','.join(map(quote,i['fields']))
        d.execute("""create table src as select * from read_csv(?,header=true,delim=',',quote='"',escape='"',strict_mode=true,all_varchar=true,nullstr='__FC_NO_NULL_7231__',auto_detect=true)""",[str(csvpath)])
        check([x[0] for x in d.execute('select * from src limit 0').description]==i['fields'],'header drift')
        key=','.join(map(quote,keys))
        missing=' or '.join(f'coalesce({quote(c)},\'\')=\'\'' for c in keys)
        day='date' in i['fields']
        stats=['count(*)',f'countif({missing})']
        if day:stats+=['min(date)','max(date)','countif(try_cast(date as date) is null)']
        if 'ticker' in i['fields']:stats+=['count(distinct ticker)']
        values=d.execute('select '+','.join(stats)+' from src').fetchone()
        n,empty=values[:2]
        check(n>0,'empty source')
        extra=d.execute(f'select coalesce(sum(n-1),0) from (select count(*) n from src group by {key} having count(*)>1)').fetchone()[0]
        if extra:
            d.execute('create table dedup as select distinct * from src')
            view='dedup'
        else:view='src'
        u=d.execute('select count(*) from '+view).fetchone()[0]
        meta.update(rows=n,unique_rows=u,duplicate_rows=n-u,conflict_excess=int(extra)-(n-u),empty_keys=empty,fields=i['fields'],primary_key=keys,quality='UNVERIFIED')
        if day:meta.update(first=values[2],last=values[3],invalid_dates=values[4])
        if 'ticker' in i['fields']:meta['symbols']=values[-1]
        if day and n>=100000:
            frequency={'fundamentals':'report','holdings':'quarter','holdings_ticker':'quarter','holdings_investor':'quarter','actions':'event','insiders':'event','events':'event'}.get(t,'1D')
            dest=out/'market=US'/('frequency='+frequency)
            dest.mkdir(parents=True)
            d.execute(f"""copy (select {cols},substr(date,1,4) as year from {view}) to '{dest}' (format parquet,compression zstd,partition_by(year))""")
        else:d.execute(f"copy {view} to '{out}/data.parquet' (format parquet,compression zstd)")
        files={str(root/f.relative_to(out)):sha(f) for f in out.rglob('*.parquet')}
        check(files,'no files')
        meta.update(files=files,completed=now())
        guard(root)
        check(not root.exists(),'existing partition')
        write(out/'manifest.json',meta)
        out.rename(root)
    verify_partition(meta)
    return meta
