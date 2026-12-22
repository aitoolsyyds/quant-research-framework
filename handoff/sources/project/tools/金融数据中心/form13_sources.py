"""Freeze public SEC 13F extracts. No vendor records, account IDs or private endpoints sent."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
import hashlib
import http.client
import os
import re
import threading
import time
import urllib.error
import urllib.request
import zipfile

from center import M,O,V,check,external_output_lock,guard,now,read,sha
from evidence import save_new

HOST='https://www.sec.gov'
CATALOG=HOST+'/data-research/sec-markets-data/form-13f-data-sets'
GUIDE=HOST+'/files/form_13f_readme.pdf'
ROOT=O/'01_原始数据源/SEC/机构持仓'/V
CODE=Path(__file__)
MINIMUM={'SUBMISSION','COVERPAGE','SUMMARYPAGE','INFOTABLE'}
lock=threading.Lock()
stop=threading.Event()
last=0.0

def index():
    html=(ROOT/'directory.html').read_text()
    parts=re.findall(r'href="(/files/[\w./-]+/form-13f-data-sets/([\w-]+)_form13f\.zip)"',html,re.I)
    urls={name:HOST+rel for rel,name in parts}
    check(len(urls)>0 and len(urls)==len(parts)==len(re.findall(r'_form13f\.zip"',html,re.I)),'SEC directory drift')
    return urls

def receipt(file,url):
    data=read(file.with_name(file.name+'.json'))
    check(file.stat().st_size==data['bytes'] and sha(file)==data['sha256'] and data['url']==url,'archive drift '+file.name)
    return data

def inspect(path,ext):
    if ext=='.pdf':
        check(path.read_bytes().startswith(b'%PDF-'),'SEC guide format')
        return {}
    if ext=='.html':
        check('Form 13F Data Sets' in path.read_text() and '_form13f.zip' in path.read_text(),'directory')
        return {}
    result={}
    with zipfile.ZipFile(path) as z:
        check(z.testzip() is None,'CRC')
        for info in z.infolist():
            name=Path(info.filename)
            if name.suffix.lower()!='.tsv':
                continue
            key=name.stem.upper()
            check(key not in result,'duplicate table '+key)
            with z.open(info) as f:
                cols=f.readline(16384).decode('utf-8-sig').rstrip('\r\n').split('\t')
            check('ACCESSION_NUMBER' in cols and len(set(cols))==len(cols),'schema '+key)
            result[key]=dict(header=cols,length=info.file_size,member=info.filename,crc=info.CRC)
        check(MINIMUM<=set(result),'incomplete 13F tables '+str(sorted(result)))
    return result

def download(name,url):
    global last
    file=ROOT/name
    meta=ROOT/(name+'.json')
    tmp=ROOT/(name+'.part')
    guard(file,3<<30)
    if meta.exists():
        if tmp.exists() and not file.exists() and read(meta)['sha256']==sha(tmp):
            tmp.rename(file)
        return receipt(file,url)
    check(not file.exists() and url.startswith(HOST+'/files/') or
          (not file.exists() and url==CATALOG),'unsafe or untracked URL')
    with lock:
        delay=last+1.15-time.monotonic()
        if delay>0:
            time.sleep(delay)
        check(not stop.is_set(),'SEC request suspended')
        last=time.monotonic()
    req=urllib.request.Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
    digest=hashlib.sha256()
    with urllib.request.urlopen(req,timeout=100) as response:
        check(response.status==200 and response.geturl()==url,'HTTP target/status')
        length=response.headers.get('Content-Length')
        with tmp.open('wb') as f:
            while chunk:=response.read(1<<20):
                f.write(chunk)
                digest.update(chunk)
                check(f.tell() < 512<<20,'archive too large')
                if f.tell()%(32<<20)==0:
                    guard(tmp,2<<30)
            f.flush()
            os.fsync(f.fileno())
        size=tmp.stat().st_size
        check(size and (length is None or int(length)==size),'length mismatch')
        payload=dict(url=url,bytes=size,http_length=length,at=now(),program=sha(CODE),
                     modified=response.headers.get('Last-Modified'),sha256=digest.hexdigest(),
                     tables=inspect(tmp,file.suffix))
    guard(tmp)
    check(sha(tmp)==payload['sha256'],'readback')
    save_new(meta,payload)
    tmp.rename(file)
    print(name,size,flush=True)
    return receipt(file,url)

def quarter(pair):
    name,url=pair
    if stop.is_set():
        return False
    try:
        download(name+'.zip',url)
        return True
    except (urllib.error.URLError,TimeoutError,ConnectionError,http.client.IncompleteRead,
            zipfile.BadZipFile,ValueError) as err:
        code=getattr(err,'code',None)
        retry=err.headers.get('Retry-After') if code else None
        if code in (401,403,429) or retry:
            stop.set()
        record=dict(at=now(),package=name,error=type(err).__name__,http=code,retry_after=retry)
        if isinstance(err,ValueError):
            record['check']=str(err)[:160]
        save_new(ROOT/(name+'-failed-'+str(time.time_ns())+'.json'),record)
        print(record,flush=True)
        return False

def run():
    guard(ROOT,6<<30)
    ROOT.mkdir(exist_ok=True,parents=True)
    catalog=download('directory.html',CATALOG)
    guide=download('guide.pdf',GUIDE)
    urls=index()
    policy=save_new(ROOT/'目录.json',dict(catalog=catalog['sha256'],guide=guide['sha256'],urls=urls))
    print('13F',len(urls),list(urls)[-1],list(urls)[0],flush=True)
    # First verify two different formats. Other packages have independent failure records.
    for q in [list(urls)[-1],list(urls)[0]]:
        if not quarter((q,urls[q])):
            if stop.is_set():
                raise RuntimeError('SEC requires attention')
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(quarter,list(urls.items())[1:-1]))
    missing=[q for q in urls if not (ROOT/(q+'.zip')).exists()]
    print('missing',missing,flush=True)
    if missing or not all(results):
        raise RuntimeError('incomplete quarterly coverage')
    save_new(ROOT/'归档清单.json',dict(policy=policy,files={q:sha(ROOT/(q+'.zip.json')) for q in urls}))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓来源.lock'):
        run()
