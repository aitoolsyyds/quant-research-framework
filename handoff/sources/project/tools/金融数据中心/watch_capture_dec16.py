"""Capture only timing and permitted short-line inputs. No factor or return engine."""
import sys
from pathlib import Path
from datetime import date, datetime
import hashlib
import urllib.error
from center import M, O, ROOT, guard, read, sha, now, write, external_output_lock, check
sys.path.insert(0,str(Path('因子研究与量化选股/长线MVP月度候选').resolve()))
import monthly_quote_capture as q
import monthly_eligibility_capture as e
from acquire import download

DAY = date(2026,12,15)
VERSION = '20261216-watch-r1'
DIR = O/'01_原始数据源/交易所官方数据'/VERSION
STAGE = M/VERSION
SRC = read(M/'冻结任务.json')
WINDOW = sorted(t for t in q.capture_calendar()[0] if t<=DAY)[-11:]
QUOTES = Path(SRC['stocks']['path']).parents[1]/VERSION


def capture(folder, name, fetch, validate):
    guard(folder)
    folder.mkdir(exist_ok=True)
    dst = folder/name
    receipt = folder/(name+'.json')
    if receipt.exists():
        meta=read(receipt)
        check(sha(dst)==meta['sha256'] and meta['version']==VERSION, name)
        check(validate(dst.read_bytes(),datetime.fromisoformat(meta['received']))==meta['rows'],name)
        return meta
    raw,start,end=fetch()
    rows=validate(raw,end)
    check(rows>0,'empty snapshot')
    digest=hashlib.sha256(raw).hexdigest()
    check(start.utcoffset() is not None and end.utcoffset() is not None and start<=end, 'capture clock')
    meta=dict(version=VERSION,requested=start.isoformat(),received=end.isoformat(),rows=rows,sha256=digest)
    guard(dst)
    if dst.exists() and sha(dst)!=digest:
        prior=dst.with_name(name+'.unconfirmed-'+sha(dst))
        check(not prior.exists(),'unconfirmed version already present')
        dst.rename(prior)
    if not dst.exists():
        tmp=dst.with_suffix('.part')
        tmp.write_bytes(raw)
        check(sha(tmp)==digest,name)
        tmp.rename(dst)
    check(sha(dst)==digest,name)
    write(receipt,meta)
    check(read(receipt)==meta,'readback')
    return meta


def quote(day):
    key=(Path.home()/'.config/quant-research/sharadar.key').read_text().strip()
    check(key,'credential')
    def validate(raw,received):
        rows=q.parse_page(raw,day,set(),received)
        check(len(rows)<q.PAGE_SIZE,'page full, require next page')
        return len(rows)
    return capture(QUOTES,day+'.csv',lambda:q.get_page(day,0,key),validate)


def bulk(t):
    task=SRC[t].copy()
    dst=Path(task['path']).parents[1]/VERSION/(t+'.zip')
    guard(dst)
    dst.parent.mkdir(exist_ok=True)
    task.update(version=VERSION,path=str(dst))
    return download(t,task)


if __name__=='__main__':
    guard(O)
    check(len(WINDOW)==11 and WINDOW[-1]==DAY,'calendar')
    with external_output_lock(M/'V3.0增量行情.lock'):
        sources={'nasdaq':lambda:capture(DIR,'nasdaqlisted.txt',lambda:e.fetch(e.DIRECTORY,'Nasdaq'),
                                          lambda raw,_:len(e.parse_directory(raw)[0])),
                 'tickers':lambda:bulk('tickers'),'actions':lambda:bulk('actions')}
        for day in reversed(WINDOW):
            sources[day.isoformat()]=lambda d=day.isoformat():quote(d)
        failures=[]
        for t,fetch in sources.items():
            try:
                result=fetch()
                print(t,result.get('rows',result.get('bytes')),result.get('received',result.get('fetched')),flush=True)
            except Exception as err:
                failures.append(t)
                code=err.code if isinstance(err,urllib.error.HTTPError) else None
                print(t,type(err).__name__,code,flush=True)
                if code in (401,403,429) or any(str(c) in str(err) for c in (401,403,429)):break
        check(not failures, 'incomplete capture '+','.join(failures))
