"""Read-only source discovery. Research reads require a published, eligible scope."""
from center import O,M,V,guard,read,check,sha,now,write
from normalize import connect,verify_partition
import duckdb,os,json
from pathlib import Path
INDEX=O/'05_检索与数据接口'
LIVE=O/'04_正式金融数据库/当前正式版本.json'
def list_fields(dataset):
    inv=read(M/'冻结任务.json')
    return {k:inv[dataset][k] for k in ['fields','pk','schema']}
def list_datasets():
    result={}
    for t,item in read(M/'冻结任务.json').items():
        path=O/'02_标准化数据'/t/V/'manifest.json'
        info=read(path) if path.exists() else {}
        result[t]=dict(id=item['id'],rows=info.get('rows'),start=info.get('first'),end=info.get('last'),quality=info.get('quality','PENDING'))
    return result
def get_version():
    if not LIVE.exists():return dict(version=None,status='UNPUBLISHED')
    ref=read(LIVE)
    path=Path(ref['manifest'])
    check(path.resolve().is_relative_to(LIVE.parent) and sha(path)==ref['sha256'],'invalid version')
    return read(path)
def get_quality(dataset):
    path=O/'03_数据质量核验'/V/(dataset+'.json')
    check(dataset in list_datasets(),'unknown dataset')
    return read(path) if path.exists() else dict(quality='PENDING')
def check_eligibility(purpose):
    version=get_version()
    if version.get('status')!='PUBLISHED':return dict(eligible=False,reason='NO_APPROVED_RELEASE')
    return version['usage'].get(purpose,dict(eligible=False,reason='OUTSIDE_SCOPE'))
def build():
    guard(INDEX)
    staging=INDEX/'候选目录.pending.duckdb'
    check(not staging.exists(),'review previous build')
    inv=read(M/'冻结任务.json')
    files={}
    with duckdb.connect(str(staging)) as db:
        db.execute("set temp_directory=?",[os.environ['TMPDIR']])
        db.execute('create schema candidate')
        db.execute('create table coverage(dataset varchar, rows_total bigint, source_sha256 varchar, quality varchar)')
        for t,item in inv.items():
            path=O/'02_标准化数据'/t/V/'manifest.json'
            meta=read(path)
            verify_partition(meta)
            files[t]=sha(path)
            paths=','.join("'"+x.replace("'","''")+"'" for x in meta['files'])
            db.execute(f"""create view candidate."{t}" as select *,'UNVERIFIED' as _quality,'{V}' as _snapshot from read_parquet([{paths}],hive_partitioning=false)""")
            n=db.execute(f'select count(*) from candidate."{t}"').fetchone()[0]
            check(n==meta['unique_rows'],'coverage')
            db.execute("insert into coverage values (?,?,?,'UNVERIFIED')",[t,n,meta['sha256']])
        db.execute("""create view candidate.identity_snapshot as select 'SHARADAR:'||permaticker security_id, "table" dataset,ticker,permaticker,nullif(regexp_extract(secfilings,'CIK=([0-9]+)',1),'') cik,cusips,figi,exchange,category security_type,location,sector,industry,isdelisted,firstpricedate,lastpricedate,'CURRENT_METADATA_ONLY' use_limit from candidate.tickers""")
        db.execute('checkpoint')
    with duckdb.connect(str(staging),read_only=True) as db:
        check(db.execute('select count(*) from coverage').fetchone()[0]==len(inv),'catalog incomplete')
        print(db.execute('select sum(rows_total) from coverage').fetchone())
    target=INDEX/('候选目录-'+V+'.duckdb')
    staging.replace(target)
    write(INDEX/'候选目录.json',dict(path=str(target),sha256=sha(target),manifests=files,created=now(),published=False))

def _research(view,purpose,bounds,conditions):
    guard()
    version=get_version()
    scope=version.get('usage',{}).get(purpose,{})
    if version.get('status')!='PUBLISHED' or not scope.get('eligible') or view not in scope.get('views',[]):
        raise PermissionError('No approved scope for '+purpose+'/'+view)
    start,end=bounds
    from datetime import date
    if not date.fromisoformat(scope['start'])<=date.fromisoformat(start)<=date.fromisoformat(end)<=date.fromisoformat(scope['end']):
        raise ValueError('Outside approved dates')
    path=Path(version['database'])
    check(path.resolve().is_relative_to(O) and sha(path)==version['database_sha256'],'invalid database')
    filters=['purpose=?','observation_date between ? and ?']
    params=[purpose,start,end]
    for name,value in conditions.items():
        filters.append(name+'=?')
        params.append(value)
    with duckdb.connect(str(path),read_only=True) as db:
        result=db.execute('select * from official.'+view+' where '+' and '.join(filters),params)
        cols=[c[0] for c in result.description]
        rows=[dict(zip(cols,r)) for r in result.fetchall()]
    if not rows or any(row.get('quality') not in ('VERIFIED','CORRECTED_VERIFIED','FILLED_VERIFIED') for row in rows):
        raise ValueError('Missing or unverified records')
    return dict(version=version['version'],purpose=purpose,rows=rows)

def get_security(security_id,day,*,purpose):
    return _research('security',purpose,(day,day),dict(security_id=security_id))
def get_universe(day,*,purpose):
    return _research('universe',purpose,(day,day),{})
def get_prices(security_id,start,end,*,basis,purpose):
    return _research('prices',purpose,(start,end),dict(security_id=security_id,basis=basis))
def get_fundamentals(security_id,day,*,dimension,purpose):
    return _research('fundamentals',purpose,(day,day),dict(security_id=security_id,dimension=dimension))
def get_actions(security_id,start,end,*,purpose):
    return _research('actions',purpose,(start,end),dict(security_id=security_id))
def get_holdings(investorid,day,*,purpose):
    return _research('holdings',purpose,(day,day),dict(investorid=investorid))
