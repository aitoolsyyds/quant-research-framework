"""One bounded second observation of the Dec 15 short window. Explicit network opt-in only."""
import argparse
from datetime import datetime,timezone
from pathlib import Path
from hashlib import sha256
import time
from watch_capture_dec16 import DIR,QUOTES,WINDOW,DAY,SRC,e,q
from watch_inputs_dec16 import cutoff
from center import M,guard,check,sha,read,write,external_output_lock
from acquire import download

VERSION='20261216-watch-r2'
ROOT=M/VERSION
CODE=Path(__file__).resolve()
REPORT=ROOT/'收件.json'
LIMIT=cutoff('short')


def fetch_one(asset,allow):
    directory=asset=='nasdaq'
    base=DIR if directory else QUOTES
    name='nasdaqlisted.txt' if directory else asset+'.csv'
    seed=base/name
    orig=read(base/(name+'.json'))
    check(sha(seed)==orig['sha256'],'prior capture')
    dest=base.parent/VERSION
    guard(dest,3<<30)
    dest.mkdir(exist_ok=True)
    path=dest/name
    proof=dest/(name+'.json')
    if proof.exists():
        r=read(proof)
        check(r['path'] in [str(seed),str(path)] and r['version']==VERSION,'path')
        raw=Path(r['path']).read_bytes()
        start,end=[datetime.fromisoformat(r[k]) for k in ('requested','received')]
    else:
        check(allow and datetime.now(timezone.utc)<LIMIT,'offline or cutoff reached')
        if directory:
            raw,start,end=e.fetch(e.DIRECTORY,'Nasdaq')
        else:
            time.sleep(1.1)
            raw,start,end=q.get_page(asset,0,(Path.home()/'.config/quant-research/sharadar.key').read_text().strip())
    check(datetime.fromisoformat(orig['received'])<start<=end,'clock')
    digest=sha256(raw).hexdigest()
    ref=seed if digest==orig['sha256'] else path
    if directory:
        data,stamp=e.parse_directory(raw)
        check(stamp<=end,'directory timestamp')
    else:
        data=q.parse_page(raw,asset,set(),end)
        check(len(data)<q.PAGE_SIZE,'pagination needed')
    check(len(data)>0,'empty')
    meta=dict(version=VERSION,asset=asset,path=str(ref),received=end.isoformat(),requested=start.isoformat(),
              rows=len(data),sha256=digest,original=orig['sha256'],in_time=end<=LIMIT,
              created=stamp.isoformat() if directory else None)
    if not proof.exists():
        if not ref.exists():
            guard(ref)
            tmp=path.with_suffix(path.suffix+'.part')
            check(not tmp.exists(),'partial capture needs review')
            tmp.write_bytes(raw)
            check(sha(tmp)==digest,'disk')
            tmp.rename(ref)
        check(sha(ref)==digest,'immutable')
        write(proof,meta)
    check(meta==read(proof) and sha(ref)==digest,'readback')
    return proof,meta


def run(allow):
    guard(ROOT,3<<30)
    ROOT.mkdir(exist_ok=True)
    check(len(WINDOW)==11 and WINDOW[-1]==DAY and str(DAY)=='2026-12-15','schedule')
    pages={}
    for asset in ['nasdaq',*map(str,reversed(WINDOW)),'tickers','actions']:
        if asset in ('tickers','actions'):
            plan=SRC[asset].copy()
            seed=Path(plan['path']).parents[1]/'20261216-watch-r1'/(asset+'.zip')
            old=read(seed.with_suffix('.json'))
            check(sha(seed)==old['sha256'],'prior archive')
            path=seed.parent.parent/VERSION/seed.name
            guard(path)
            path.parent.mkdir(exist_ok=True)
            proof=path.with_suffix('.json')
            check(not path.with_suffix('.partial').exists(),'partial ZIP')
            plan.update(version=VERSION,path=str(path))
            r=download(asset,plan,verify=not allow or datetime.now(timezone.utc)>=LIMIT)
            at=datetime.fromisoformat(r['fetched'])
            check(datetime.fromisoformat(old['fetched'])<at,'old snapshot')
            row=dict(asset=asset,path=str(path),received=r['fetched'],sha256=r['sha256'],original=old['sha256'],in_time=at<=LIMIT)
        else:
            proof,row=fetch_one(asset,allow)
        pages[asset]=dict(row,receipt=str(proof),receipt_sha=sha(proof))
        print(asset,row['received'],row['sha256']==row['original'],flush=True)
    doc=dict(program=sha(CODE),pages=pages,cutoff=LIMIT.isoformat(),signal=str(DAY),version=VERSION,
             formal=False,returns_read=False,scope='独立二次收件，目录变更不能倒推观察日。未确认最终截止版本。')
    if not REPORT.exists():write(REPORT,doc)
    check(read(REPORT)==doc,'receipt')
    print(REPORT,sha(REPORT))


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'V3.0增量行情.lock'):
        run(parser.parse_args().fetch)
