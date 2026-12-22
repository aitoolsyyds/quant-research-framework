"""Bind receipt timestamps to actual file versions, without estimating vendor release times."""
from delivery_scope_v321 import ROOT,PLAN,scope,guard,M,bind,read,sha,check,Path,external_output_lock,connect,CAL,REPORT
from research_delivery import B,O,V,OLD,SNAP
from center import PREV,write
from trial_v32 import csvfile,record
from tempfile import TemporaryDirectory
from datetime import datetime
from pathlib import Path
import json,hashlib
SCRIPT=Path(__file__).resolve()
AUDITS={'fundamentals':'550aba38369390f2ad386230fef1f84d5d9cc7b5959bb0805234b8b83d34d1c9',
        'tickers':'401cf74a8e2db68c2027af9c3c9f3ca47cfa59954b040532bf69ce08983b9e8e'}
def archive(db):
    cfg=scope(db)
    pins=cfg['pins'].copy()
    bind(PLAN,'94274bf220c231b9c71b7aca129ddf8fac5d56c23a772fbfd744f4a26d507866',pins)
    check(read(PLAN)==cfg,'plan changed')
    report=read(REPORT)
    for p in OLD,SNAP:bind(p,report['source'][str(p)],pins)
    prev=PREV/'财报API取回.json'
    bind(prev,'396469acacc06a8d6013b655bbeebfee7ee89c1fca2830379283d2f53cb2bc30',pins)
    extra=read(prev)
    bind(PREV/'fundamentals.zip',extra['sha256'],pins)
    check(extra['years']=='full' and extra['http']==200,'prior retrieval')
    bins=report['batches']
    ver=read(OLD)['snapshot']
    times={}
    for name,h in AUDITS.items():
        z=B/'raw'/(name+'.zip')
        item,=[r for r in read(OLD)['tables'] if r['table']==name]
        bind(z,bins[ver][name]['sha256'],pins)
        a=B/'clean'/(name+'.audit.json')
        bind(a,h,pins)
        audit=read(a)
        check(item['sha256']==audit['source_sha256']==pins[str(z)] and audit['source_zip_crc_verified'] and
               item['completed_at']==bins[ver][name]['received'],'old batch')
        db.read_parquet(bind(B/'clean'/(name+'.parquet'),audit['parquet_sha256'],pins)).create_view('old_'+name)
        z=Path(read(SNAP)[name]['path'])
        bind(z,bins[V][name]['sha256'],pins)
        ref=O/'02_标准化数据'/name/V/'manifest.json'
        bind(ref,report['source'][str(ref)],pins)
        bind(z.with_suffix('.json'),report['source'][str(z.with_suffix('.json'))],pins)
        md=read(ref)
        check(md['sha256']==pins[str(z)]==read(z.with_suffix('.json'))['sha256'] and
          md['fetched']==bins[V][name]['received'] and md['years']=='full','new batch')
        if name=='fundamentals':check(md['sha256']==extra['sha256'] and md['bytes']==extra['bytes'],'third version')
        db.read_parquet([bind(Path(p),s,pins) for p,s in md['files'].items()],hive_partitioning=False).create_view('new_'+name)
        for batch,v in [('old',ver),('new',V)]:
            times[batch+'_'+name]=bins[v][name]['received']
    times['same_content_check']=extra['checked']
    check(datetime.fromisoformat(times['old_fundamentals'])<datetime.fromisoformat(extra['checked'])<datetime.fromisoformat(times['new_fundamentals']),'times')
    pins[str(SCRIPT)]=sha(SCRIPT)
    q=db.execute
    for k in ['old','new']:
        q(f"""create temp table {k}_id as select permaticker,'SHARADAR:'||permaticker sid,ticker,exchange,category,currency,
             isdelisted,regexp_extract(secfilings,'CIK=([0-9]+)',1) cik from {k}_tickers where "table"='fundamentals'""")
        check(q(f'select count(*)=count(distinct ticker) and count(*)=count(distinct sid) from {k}_id').fetchone()[0],'master')
        q(f"""create temp table {k}_f as select i.*,f.ticker code,f.dimension,f.date as file_day,f.reportperiod,f.gp,f.assets,
            f.lastupdated,f.fiscalperiod from {k}_fundamentals f left join {k}_id i using(ticker)
            where f.dimension='ARY' or (f.dimension='ARQ' and f.date between '2026-11-01' and '2026-12-11')""")
        check(q(f"""select count(*)=count(distinct(code,dimension,file_day,reportperiod)) from {k}_f""").fetchone()[0],'nonunique')
    return pins,times
def save(tmp,dest,program,pins,times,stats,description):
    r=dest/'核对.json'
    doc=dict(program=sha(program),pins=pins,files={f.name:sha(f) for f in tmp.iterdir()},times=times,
        stats=stats,formal=False,returns_read=False,labels_released=False,scope=description)
    write(tmp/r.name,doc)
    if not dest.exists():tmp.rename(dest)
    check(read(r)==doc and all(sha(dest/f)==h for f,h in doc['files'].items()),'readback')
    record('03',r)
    print(dest.name,sha(r),stats)

