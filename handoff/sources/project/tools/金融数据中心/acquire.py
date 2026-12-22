import csv, hashlib, io, os, shutil, time, urllib.request, urllib.error, zipfile
from pathlib import Path
from center import M, O, address, check, guard, now, read, sha, write

def retry(op,sleep=time.sleep):
    for i in range(4):
        try:return op()
        except urllib.error.HTTPError as e:
            if i==3 or e.code not in (429,500,502,503,504):raise
            delay=e.headers.get('Retry-After','')
            if delay and not delay.isdecimal():
                import email.utils
                delay=max(0,email.utils.parsedate_to_datetime(delay).timestamp()-time.time())
            sleep(max(2**(i+1),float(delay or 0)))
        except (urllib.error.URLError,TimeoutError,ConnectionError):
            if i==3:raise
            sleep(2**(i+1))

def receive(stream,tmp):
    size=int(stream.headers.get('Content-Length',0))
    guard(tmp,size)
    h=hashlib.sha256()
    with tmp.open('wb') as f:
        while block:=stream.read(4<<20):
            f.write(block)
            h.update(block)
        f.flush()
        os.fsync(f.fileno())
        if size and f.tell()!=size:raise ConnectionError('truncated')
    check(h.hexdigest()==sha(tmp),'disk hash')
    return dict(bytes=tmp.stat().st_size,sha256=h.hexdigest(),modified=stream.headers.get('Last-Modified'),etag=stream.headers.get('ETag'))

def validate(p,fields,expected):
    guard(p)
    check(sha(p)==expected,'hash mismatch')
    with zipfile.ZipFile(p) as z:
        check(len(z.infolist())==1,'unexpected members')
        info=z.infolist()[0]
        check(info.filename.endswith('.csv'),'not CSV')
        with z.open(info) as f:
            header=next(csv.reader([f.readline().decode('utf-8-sig').strip()]))
            check(header==fields,'schema mismatch')
            while f.read(8<<20):pass
    return dict(member=info.filename,crc=info.CRC,expanded=info.file_size)
def download(t,i,verify=False):
    p=Path(i['path'])
    guard(p)
    receipt=p.with_suffix('.json')
    if receipt.exists():
        meta=read(receipt)
        check(meta['task']==i['id'] and meta['version']==i['version'],'receipt mismatch')
        validate(p,i['fields'],meta['sha256'])
        return meta
    check(not verify,'missing receipt')
    tmp=p.with_suffix('.partial')
    def pull():
        with urllib.request.urlopen(address(t),timeout=120) as r:
            check(r.status==200 and r.url.startswith('https://'),'HTTP status')
            return receive(r,tmp)
    meta=retry(pull)
    meta.update(validate(tmp,i['fields'],meta['sha256']))
    meta.update(task=i['id'],table=t,version=i['version'],fetched=now(),endpoint=i['endpoint'],years='full')
    if p.exists():check(sha(p)==meta['sha256'],'uncommitted previous snapshot differs')
    tmp.replace(p)
    write(receipt,meta)
    return meta
