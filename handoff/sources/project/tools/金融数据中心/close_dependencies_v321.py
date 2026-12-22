"""Complete the dependent 11-day window following three observed closing revisions. No later trade dates."""
from refresh_short_v321 import download,SRC,WINDOW, e,q,DIR,QUOTES,LIMIT,DAY,REPORT as PREV
from center import M,guard,check,sha,read,write,external_output_lock
from pathlib import Path
from datetime import datetime,timezone
from hashlib import sha256
from tempfile import TemporaryDirectory
import sys
CODE=Path(__file__).resolve()
VERSION='20261216-watch-r3'
ROOT=M/VERSION
PART=ROOT/'日末补件.json'
REPORT=ROOT/'收件.json'
DAYKEY=str(DAY)

def ingest(key,allow,old):
    folder=DIR if key=='nasdaq' else QUOTES
    path=folder.parent/VERSION/('nasdaqlisted.txt' if key=='nasdaq' else key+'.csv')
    orig=Path(old['path'])
    proof=path.with_suffix(path.suffix+'.json')
    guard(path,3<<30)
    path.parent.mkdir(exist_ok=True)
    check(sha(Path(old['receipt']))==old['receipt_sha'] and sha(orig)==old['sha256'],'R2')
    if proof.exists():
        r=read(proof)
        data=Path(r['path']).read_bytes()
        start,end=[datetime.fromisoformat(r[k]) for k in ['requested','received']]
    else:
        check(not path.exists() and allow and datetime.now(timezone.utc)<LIMIT,'offline or cutoff')
        if key=='nasdaq':
            data,start,end=e.fetch(e.DIRECTORY,'Nasdaq')
        else:
            check(key in list(map(str,WINDOW)),'window only')
            import time
            time.sleep(1.1)
            data,start,end=q.get_page(key,0,(Path.home()/'.config/quant-research/sharadar.key').read_text().strip())
    check(datetime.fromisoformat(old['received'])<start<=end<=datetime.now(timezone.utc),'receipt time')
    h=sha256(data).hexdigest()
    dest=orig if old['sha256']==h else path
    stamp=None
    if key=='nasdaq':
        rows,t=e.parse_directory(data)
        stamp=t.isoformat()
        check(t<=end,'future directory')
    else:
        rows=q.parse_page(data,key,set(),end)
        check(0<len(rows)<q.PAGE_SIZE,'coverage')
    note=dict(version=VERSION,asset=key,original=old['sha256'],requested=start.isoformat(),received=end.isoformat(),created=stamp,
        in_time=end<=LIMIT,path=str(dest),sha256=h,rows=len(rows))
    if not proof.exists():
        with TemporaryDirectory(dir=path.parent) as td:
            pending=Path(td)/proof.name
            if dest==path:
                temp=Path(td)/path.name
                temp.write_bytes(data)
                check(sha(temp)==h,'digest')
                temp.rename(path)
            write(pending,note)
            pending.rename(proof)
    check(read(proof)==note and sha(dest)==h,'stored')
    return dict(note,receipt=str(proof),receipt_sha=sha(proof))
def run(allow):
    guard(ROOT,4<<30)
    check(sha(PREV)=='d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27' and
          sha(PART)=='c876d7d893092c370882a091dd13c6b9761788ebbfae3afde12a3cd2858b80c6','input')
    prior=read(PREV)
    pages={}
    for key in [DAYKEY,'nasdaq',*map(str,reversed(WINDOW[:-1])),'tickers','actions']:
        old=prior['pages'][key]
        if key not in ('tickers','actions'):
            row=ingest(key,allow,old)
            if key in (DAYKEY,'nasdaq'):check(row==read(PART)['pages'][key],'first part')
        else:
            check(sha(Path(old['receipt']))==old['receipt_sha'] and sha(Path(old['path']))==old['sha256'],'R2')
            path=Path(old['path']).parent.parent/VERSION/(key+'.zip')
            guard(path,4<<30)
            path.parent.mkdir(exist_ok=True)
            check(not path.with_suffix('.partial').exists(),'partial ZIP')
            task=dict(SRC[key],version=VERSION,path=str(path))
            r=download(key,task,verify=not allow or datetime.now(timezone.utc)>=LIMIT)
            at=datetime.fromisoformat(r['fetched'])
            check(datetime.fromisoformat(old['received'])<at<=datetime.now(timezone.utc),'clock')
            proof=path.with_suffix('.json')
            row=dict(asset=key,path=str(path),received=at.isoformat(),sha256=r['sha256'],original=old['sha256'],
                in_time=at<=LIMIT,receipt=str(proof),receipt_sha=sha(proof))
        pages[key]=row
        print(key,row['rows'] if key not in ('tickers','actions') else 'bulk',row['original']==row['sha256'],flush=True)
    check(set(pages)==set(prior['pages']) and all(r['in_time'] for r in pages.values()),'time and coverage')
    doc=dict(program=sha(CODE),pages=pages,cutoff=LIMIT.isoformat(),signal=DAYKEY,prior=sha(PREV),version=VERSION,
        formal=False,returns_read=False,scope='末日出现收盘修订，复查整个依赖窗口与主档、行动。截止前隔离试排。')
    if not REPORT.exists():write(REPORT,doc)
    check(read(REPORT)==doc,'report')
    print(sha(REPORT))
if __name__=='__main__':
    with external_output_lock(M/'V3.0增量行情.lock'):
        run(sys.argv[1:]==['--fetch'])

