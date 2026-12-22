"""Download a second, immutable EDGAR bulk release. Never replace the input of the first study."""
import os
from pathlib import Path
import sys
from urllib.request import Request,urlopen
import zipfile

from center import M,V,check,guard,external_output_lock,sha,read,now
from event_quarter import BASE
from evidence import save_new

SCRIPT=Path(__file__)
URL='https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip'
HEADERS={'User-Agent': 'Quant research contact contact.invalid'}
RELEASE=dict(modified='Sat, 12 Dec 2026 05:58:52 GMT',etag='"0d4133dcd0d0eda77031202678dc1426-189"',bytes=1585130406)
DEST=BASE/'submissions-20261212'
PACKAGE=DEST/'submissions.zip'
RECEIPT=DEST/'归档复读.json'

def fetch():
    guard(DEST,6<<30)
    DEST.mkdir(parents=True,exist_ok=True)
    header=DEST/'来源.json'
    spec=dict(url=URL,release=RELEASE,version=V,program=sha(SCRIPT))
    save_new(header,spec)
    partial=DEST/'submissions.zip.part'
    if not PACKAGE.exists():
        size=RELEASE['bytes']
        start=partial.stat().st_size if partial.exists() else 0
        check(0<=start<=size,'partial length')
        if start<size:
            headers=dict(HEADERS)
            if start:
                headers.update({'Range':f'bytes={start}-','If-Range':RELEASE['etag']})
            with urlopen(Request(URL,headers=headers),timeout=90) as r:
                check(r.geturl()==URL and r.headers.get('ETag')==RELEASE['etag'] and
                    r.headers.get('Last-Modified')==RELEASE['modified'],'different SEC revision')
                check(r.status==(206 if start else 200) and int(r.headers.get('Content-Length','0'))==size-start,'HTTP or size')
                if start:
                    check(r.headers.get('Content-Range')==f'bytes {start}-{size-1}/{size}','range mismatch')
                total=start
                with partial.open('ab' if start else 'wb') as out:
                    while True:
                        chunk=r.read(4<<20)
                        if not chunk:
                            break
                        guard(partial,size-total+2**30)
                        check(out.tell()==total and total+len(chunk)<=size,'transfer position')
                        out.write(chunk)
                        total+=len(chunk)
                        if total%(128<<20)<len(chunk):
                            out.flush()
                            os.fsync(out.fileno())
                            print(total,size,flush=True)
                    out.flush()
                    os.fsync(out.fileno())
                check(total==size,'incomplete release')
        guard(DEST,4<<30)
        h=sha(partial)
        with zipfile.ZipFile(partial) as z:
            check(len(z.filelist)==len(z.NameToInfo) and z.testzip() is None,'CRC or duplicate member')
            entries=len(z.filelist)
        validated=DEST/'已核下载.json'
        if not validated.exists():
            save_new(validated,dict(source=sha(header),digest=h,entries=entries,crc=True,at=now()))
        check(read(validated)['digest']==h and read(validated)['source']==sha(header),'staged source')
        partial.rename(PACKAGE)
    valid=read(DEST/'已核下载.json')
    check(valid['source']==sha(header) and valid['digest']==sha(PACKAGE) and valid['crc'] and
         PACKAGE.stat().st_size==RELEASE['bytes'],'published raw')
    print(save_new(RECEIPT,dict(**valid,metadata=sha(DEST/'已核下载.json'),path=str(PACKAGE),version=V)),valid)

def verify():
    guard(DEST)
    item=read(RECEIPT)
    check(item['source']==sha(DEST/'来源.json') and read(DEST/'来源.json')==dict(url=URL,release=RELEASE,
        version=V,program=sha(SCRIPT)) and item['metadata']==sha(DEST/'已核下载.json') and
        item['digest']==sha(PACKAGE)==read(DEST/'已核下载.json')['digest'] and item['crc']
        and PACKAGE.stat().st_size==RELEASE['bytes'] and item['path']==str(PACKAGE),'bulk receipt')
    return sha(RECEIPT)

if __name__=='__main__':
    with external_output_lock(M/'SEC新增历史包.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'mode')
        if '--fetch' in sys.argv:
            fetch()
        print(verify())
