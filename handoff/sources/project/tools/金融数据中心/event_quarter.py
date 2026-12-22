"""Retain SEC quarterly master index snapshots as independent coverage evidence for D008 dates."""
from datetime import date
import hashlib
import io
from pathlib import Path
import sys
import tempfile
from urllib.request import Request,urlopen
import zipfile

from center import O,M,V,read,guard,check,sha,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new

SCRIPT=Path(__file__)
OUT=WORK/'事件索引补充'/sha(SCRIPT)[:16]
BASE=O/'01_原始数据源/SEC/信息披露时间'/V

def source(qtr,online):
    path=BASE/qtr
    guard(path,4<<30)
    path.parent.mkdir(parents=True,exist_ok=True)
    url='https://www.sec.gov/Archives/edgar/full-index/'+qtr.replace('-','/')+'/master.zip'
    if not path.exists():
        check(online,'index not cached')
        with urlopen(Request(url,headers={'User-Agent': 'Quant research contact contact.invalid'}),timeout=60) as r:
            check(r.status==200 and r.geturl()==url,'SEC index')
            payload=r.read(80000000)
            size=r.headers.get('Content-Length')
            check(1000<len(payload)<80000000 and (not size or int(size)==len(payload)),'index truncated')
            meta=dict(url=url,at=now(),length=len(payload),sha256=hashlib.sha256(payload).hexdigest(),
              status=r.status,modified=r.headers.get('Last-Modified'),etag=r.headers.get('ETag'))
        with zipfile.ZipFile(io.BytesIO(payload)) as z:
            check(z.testzip() is None and z.namelist().count('master.idx')==1,'quarter archive')
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            fp=Path(tmp)/'master.zip'
            fp.write_bytes(payload)
            check(sha(fp)==meta['sha256'],'source readback')
            save_new(fp.parent/'原始来源.json',meta)
            fp.parent.rename(path)
    p=path/'master.zip'
    info=read(path/'原始来源.json')
    check(info['status']==200 and info['url']==url and p.stat().st_size==info['length'] and sha(p)==info['sha256'],'source proof')
    return p

if __name__=='__main__':
    with external_output_lock(M/'季度索引核对.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'mode')
        p=source('2026-QTR4','--fetch' in sys.argv)
        with zipfile.ZipFile(p) as z:
            check(z.testzip() is None,'CRC')
            data=z.read('master.idx').splitlines()
            print(len(data),data[:8],data[-1][:110],sha(p))
