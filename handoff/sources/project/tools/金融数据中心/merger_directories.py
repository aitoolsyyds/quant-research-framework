"""Check or replenish the SEC directory pages for the frozen filing count exceptions."""
from pathlib import Path
import argparse,re,time
from center import guard,check,M,read,sha,external_output_lock
from merger_source import RAW,fetch
from merger_filings_review import sources,directory
from symbol_documents import parse

def run(limit):
    tasks,refs=sources()
    pending=0
    requested=0
    matched=0
    for key,row in tasks.items():
        f=Path(refs[key]['path'])
        h,_=parse(row,refs[key])
        header=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',f.read_bytes())[1])
        if header==len(h['docs']):continue
        p=f.with_name(f.stem+'-index.htm')
        guard(p,3<<30)
        if not p.exists():
            if requested>=limit:
                pending+=1
                continue
            check(not p.with_suffix('.htm.json').exists() and not p.with_suffix('.part').exists(),'残件须先核对')
            time.sleep(1.1)
            receipt,text=fetch(str(p.relative_to(RAW)))
            check(sha(p)==receipt['sha256'] and f.name in text,'整件')
            requested+=1
        directory(f,h)
        matched+=1
    check(matched+pending==16,'变动')
    print(dict(directories=matched,missing=pending,downloaded=requested))
    check(not pending,'目录不全')
if __name__=='__main__':
    args=argparse.ArgumentParser()
    args.add_argument('--fetch-limit',type=int,default=0)
    n=args.parse_args().fetch_limit
    check(0<=n<=16,'范围')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
