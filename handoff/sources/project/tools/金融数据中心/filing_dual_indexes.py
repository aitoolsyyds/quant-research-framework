"""Refresh the public directory for only anomalous submissions in the period and currency cohort."""
import argparse, time,re
from center import guard,M,read,sha,check,external_output_lock
from filing_dual_sources import SCOPE,REPORT,path,RAW,fetch
def indexes():
    check(sha(REPORT)=='e17b0b247782c4aff244c60d53ef7cf448e937224e475cfaf8baaa346ebc8417' and read(REPORT)['binding']==sha(SCOPE),'范围')
    items={}
    for k,t in read(SCOPE)['tasks'].items():
        f=path(t)
        check(sha(f)==read(REPORT)['files'][k]['digest'],'来源')
        b=f.read_bytes()
        count=int(re.search(rb'PUBLIC DOCUMENT COUNT:\s*(\d+)',b)[1])
        if count!=b.count(b'<DOCUMENT>'):items[k]=f.with_name(f.stem+'-index.htm')
    check(len(items)==17,'差异件')
    return items
def run(limit):
    requested=0
    for k,p in indexes().items():
        guard(p,3<<30)
        if not p.exists():
            if requested>=limit:continue
            check(not p.with_suffix('.htm.json').exists() and not p.with_suffix('.part').exists(),'部分文件')
            time.sleep(1.1)
            fetch(str(p.relative_to(RAW)))
            requested+=1
        meta=read(p.with_suffix('.htm.json'))
        check(sha(p)==meta['sha256'] and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW)) and
              (k+'.txt').encode() in p.read_bytes(),'目录')
        print(k,flush=True)
    check(all(p.exists() for p in indexes().values()),'目录未齐')
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('--fetch-limit',type=int,default=0)
    n=a.parse_args().fetch_limit
    check(0<=n<=17,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
