"""Resolve gaps in a dated SEC archive without overwriting or backdating its contents."""
from pathlib import Path
import hashlib
import json
import os
import re
import time
import urllib.request
import urllib.error

from center import O,M,V,read,sha,guard,check,now,external_output_lock
from evidence import save_new
from form13_times import OUT as EDGAR,FORMS,FIELDS

ROOT=O/'01_原始数据源/SEC/机构持仓'/V/'申报索引补查'

def missing():
    catalog=read(EDGAR/'全量管理人索引.json')
    check(catalog['policy']==sha(EDGAR/'范围.json'),'source drift')
    absent=[]
    for name,digest in catalog['parts'].items():
        path=EDGAR/name/'分片.json'
        check(sha(path)==digest,'manager batch')
        for cik,r in read(path)['people'].items():
            if r['missing']:
                check(r['missing']==['CIK'+cik+'.json'] and re.fullmatch(r'\d{10}',cik),'history gap')
                absent.append(cik)
    check(len(set(absent))==len(absent)==catalog['incomplete_managers'],'manager coverage')
    return sorted(absent)

def run():
    guard(ROOT,1<<30)
    ROOT.mkdir(parents=True,exist_ok=True)
    for cik in missing():
        key='CIK'+cik+'.json'
        url='https://data.sec.gov/submissions/'+key
        path=ROOT/key
        meta=path.with_suffix('.json.meta')
        if not path.exists():
            time.sleep(1.5)
            request=urllib.request.Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
            try:
                with urllib.request.urlopen(request,timeout=35) as f:
                    body=f.read(32<<20)
                    check(f.status==200 and f.geturl()==url and 0<len(body)<32<<20 and
                          int(f.headers.get('Content-Length',len(body)))==len(body),'SEC response')
            except (urllib.error.URLError,TimeoutError,ConnectionError) as err:
                code=getattr(err,'code',None)
                retry=err.headers.get('Retry-After') if code else None
                save_new(ROOT/(cik+'-failed-'+str(time.time_ns())+'.json'),
                         dict(at=now(),url=url,error=type(err).__name__,http=code,retry=retry))
                print(cik,code,type(err).__name__,flush=True)
                if code in (401,403,429) or retry:
                    raise RuntimeError('SEC request suspended') from err
                continue
            data=json.loads(body)
            check(int(data['cik'])==int(cik) and 'filings' in data,'issuer mismatch')
            tmp=path.with_suffix('.json.part')
            with tmp.open('wb') as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            check(hashlib.sha256(body).hexdigest()==sha(tmp),'digest')
            if not meta.exists():
                save_new(meta,dict(url=url,bytes=len(body),at=now(),sha256=sha(tmp)))
            check(read(meta)['sha256']==sha(tmp),'changed while recovering')
            tmp.rename(path)
        info=read(meta)
        check(sha(path)==info['sha256'] and info['url']==url and path.stat().st_size==info['bytes'],'reference')
        filings=read(path)['filings']
        f=filings['recent']
        check(len({len(f[c]) for c in FIELDS})==1,'structure')
        print(cik,sum(k in FORMS for k in f['form']),len(filings['files']),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'机构补充申报.lock'):
        run()
