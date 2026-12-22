"""Capture identity evidence on explicit invocation. No scheduler, no outgoing project records."""
from center import O,M,now,guard,check,read,sha,write,external_output_lock
from datetime import datetime,timezone
from urllib.request import Request,urlopen
from tempfile import TemporaryDirectory
from pathlib import Path
import hashlib,json,time,re,sys

BASE=O/'01_原始数据源/SEC/公司身份信息/按时点收件'
CATALOG='company_tickers_exchange.json'
HOST='https://www.sec.gov/files/'+CATALOG
USER='Quant research contact contact.invalid'


def inspect(name,payload):
    data=json.loads(payload)
    if name==CATALOG:
        check(data['fields']==['cik','name','ticker','exchange'] and len(data['data'])>1000,'exchange schema')
        check(all(len(r)==4 and isinstance(r[0],int) for r in data['data']),'exchange data')
        return len(data['data'])
    check(int(data['cik'])==int(name[3:13]),'issuer')
    rows=data['filings']['recent']
    n=len(rows['accessionNumber'])
    check(len(set(rows['accessionNumber']))==n and n>0 and all(len(rows[k])==n for k in (
          'form','filingDate','acceptanceDateTime','primaryDocument')),'accessions')
    return n


def capture(folder,name):
    check(name==CATALOG or re.fullmatch(r'CIK[0-9]{10}\.json',name),'resource')
    url=HOST if name==CATALOG else 'https://data.sec.gov/submissions/'+name
    guard(folder,2<<30)
    dest=folder/name[:-5]
    if not dest.exists():
        time.sleep(1.5)
        start=now()
        with urlopen(Request(url,headers={'User-Agent':USER}),timeout=40) as f:
            raw=f.read(32<<20)
            end=now()
            check(f.status==200 and f.geturl()==url and 0<len(raw)<32<<20 and
                  int(f.headers.get('Content-Length',len(raw)))==len(raw),'response')
            meta=dict(url=url,requested=start,received=end,bytes=len(raw),modified=f.headers.get('Last-Modified'),
                      sha256=hashlib.sha256(raw).hexdigest(),rows=inspect(name,raw))
        with TemporaryDirectory(dir=folder) as temp:
            tmp=Path(temp)
            (tmp/name).write_bytes(raw)
            write(tmp/'receipt.json',meta)
            check(sha(tmp/name)==meta['sha256'] and read(tmp/'receipt.json')==meta,'capture')
            guard(dest)
            tmp.rename(dest)
    p=dest/name
    r=read(dest/'receipt.json')
    check(r['url']==url and sha(p)==r['sha256'] and p.stat().st_size==r['bytes'] and
         r['rows']==inspect(name,p.read_bytes()) and datetime.fromisoformat(r['requested'])<=
         datetime.fromisoformat(r['received'])<=datetime.now(timezone.utc),'readback')
    print(name,r['received'],r['sha256'][:16],r['rows'],flush=True)
    return p


def run(version,codes):
    check(re.fullmatch(r'[0-9]{8}-r[0-9]+',version),'version')
    folder=BASE/version
    guard(folder,2<<30)
    with external_output_lock(M/'V3.1证券收件.lock'):
        folder.mkdir(parents=True,exist_ok=True)
        p=capture(folder,CATALOG)
        issuers=set()
        for key in codes:
            if re.fullmatch(r'\d{1,10}',key):
                issuers.add(int(key))
            else:
                check(re.fullmatch('[A-Z]{1,6}',key),'ticker')
                matches=[r[0] for r in read(p)['data'] if r[2]==key]
                print(key,matches,flush=True)
                issuers.update(matches)
        for cik in sorted(issuers):
            capture(folder,f'CIK{cik:010}.json')


if __name__=='__main__':
    run(sys.argv[1],sys.argv[2:])
