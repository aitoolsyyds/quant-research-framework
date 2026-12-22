"""Pre-cutoff targeted receipt for the 46 observed quote gaps. No later trade dates."""
from refresh_short_v321 import e,q,DIR,QUOTES,LIMIT,DAY,REPORT as PREV
from center import M,guard,check,sha,read,write,external_output_lock
from pathlib import Path
from datetime import datetime,timezone
from hashlib import sha256
from tempfile import TemporaryDirectory
import sys
CODE=Path(__file__).resolve()
VERSION='20261216-watch-r3'
ROOT=M/VERSION
REPORT=ROOT/'日末补件.json'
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
            check(key=='2026-12-15','signal only')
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
    guard(ROOT,3<<30)
    ROOT.mkdir(exist_ok=True)
    check(sha(PREV)=='d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27','capture')
    d=read(PREV)
    check(DAYKEY==d['signal'] and LIMIT.isoformat()==d['cutoff'],'clock')
    pages={k:ingest(k,allow,d['pages'][k]) for k in [DAYKEY,'nasdaq']}
    doc=dict(program=sha(CODE),pages=pages,cutoff=LIMIT.isoformat(),signal=DAYKEY,prior=sha(PREV),version=VERSION,
        formal=False,returns_read=False,scope='仅核末日46处缺件及目录时点。其余依赖仍为R2，不以补件代替完整当期。')
    if not REPORT.exists():write(REPORT,doc)
    check(read(REPORT)==doc,'report')
    print(sha(REPORT),[(k,r['rows'],r['received'],r['created'],r['original']==r['sha256']) for k,r in pages.items()])
if __name__=='__main__':
    with external_output_lock(M/'V3.0增量行情.lock'):
        run(sys.argv[1:]==['--fetch'])

