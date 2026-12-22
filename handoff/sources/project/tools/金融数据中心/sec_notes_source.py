from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from urllib.request import Request,urlopen
from urllib.parse import urljoin
import re
page="https://www.sec.gov/data-research/sec-markets-data/financial-statement-notes-data-sets"
def sec(url):
 return urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=100)

import os,hashlib,zipfile
from evidence import save_new
from tempfile import TemporaryDirectory
ROOT=O/'01_原始数据源/SEC/财务报表数据集/披露附注'
def take(name,maximum):
 guard(ROOT,14<<30); ROOT.mkdir(exist_ok=True,parents=True)
 dest=ROOT/name
 url='https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/'+name+'_notes.zip'
 check(re.fullmatch(r'20\d\d(?:q[1-4]|_(?:0[1-9]|1[012]))',name),'版本')
 src=dest/'原包.zip';rc=dest/'来源.json'
 if not dest.exists():
  with TemporaryDirectory(dir=ROOT) as td:
   dest0=Path(td);p=dest0/src.name
   with sec(url) as r,p.open('xb') as f:
    check(r.status==200 and r.geturl()==url,'下载地址')
    length=int(r.headers['Content-Length']) if r.headers.get('Content-Length') else None
    size=0
    while b:=r.read(2**20):
     if not size:check(b.startswith(b'PK\x03\x04'),'格式')
     size+=len(b);check(size<=maximum,'超过容量');
     if size%(64<<20)==0:guard(ROOT,14<<30)
     f.write(b)
    f.flush();os.fsync(f.fileno())
    check(not length or length==size,'长度')
    changed=r.headers.get('Last-Modified')
   with zipfile.ZipFile(p) as z:
    members=z.namelist()
    check(len(set(members))==len(members) and z.testzip() is None,'CRC')
   info=dict(url=url,index=page,bytes=size,at=now(),modified=changed,sha256=sha(p),members=members)
   save_new(dest0/rc.name,info);dest0.rename(dest)
 info=read(rc);check(src.stat().st_size==info['bytes'] and sha(src)==info['sha256'] and info['url']==url,'原包')
 return src,rc

from center import now
import argparse,time
from collections import Counter
INDEX=ROOT/'目录'/sha(SCRIPT)[:16]
def catalog(limit):
    guard(ROOT,14<<30)
    header=INDEX/'目录.json'
    if not header.exists():
        check(limit>0,'待冻结目录')
        with sec(page) as r:
            check(r.geturl()==page and r.status==200,'官网')
            body=r.read()
        names={}
        for url0 in re.findall(r'href="([^"]+\.zip)"',body.decode()):
            url=urljoin(page,url0)
            m=re.fullmatch(r'https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/(20\d\d(?:q[1-4]|_(?:0[1-9]|1[012])))_notes.zip',url)
            if m:
                check(m[1] not in names,'重复入口');names[m[1]]=url
        check(all(n in names for n in ('2025_12','2019q3','2018q4','2025_11')),'目标目录')
        INDEX.parent.mkdir(parents=True,exist_ok=True)
        with TemporaryDirectory(dir=INDEX.parent) as t:
            p=Path(t)/'SEC.html';p.write_bytes(body)
            save_new(p.parent/header.name,dict(url=page,at=now(),sha256=sha(p),program=sha(SCRIPT),names=names))
            p.parent.rename(INDEX)
    info=read(header)
    check(info['sha256']==sha(INDEX/'SEC.html') and info['program']==sha(SCRIPT) and info['url']==page,'目录')
    return info['names']
def run(names,limit):
    links=catalog(limit)
    check(set(names)<=set(links) and len(names)==len(set(names)),'非目录或重复')
    for name in names:
        fresh=not (ROOT/name).exists()
        if fresh:
            check(limit>0,'缺缓存 '+name);limit-=1
            time.sleep(.7)
        print('read',name,fresh,flush=True)
        src,rc=take(name,1024<<20)
        check(read(rc)['url']==links[name],'链接')
        counts=Counter()
        with zipfile.ZipFile(src) as z,z.open('txt.tsv') as f:
            fields=f.readline().decode().strip().split('\t')
            check(fields[:3]==['adsh','tag','version'],'字段')
            for b in f:
                tag=b.split(b'\t',2)[1]
                if tag in (b'TradingSymbol',b'Security12bTitle',b'SecurityExchangeName',b'EntityCentralIndexKey'):
                    counts[tag.decode()]+=1
        print(name,sha(rc),read(rc)['bytes'],dict(counts),flush=True)
if __name__=='__main__':
    a=argparse.ArgumentParser();a.add_argument('--fetch-limit',type=int,default=0);a.add_argument('names',nargs='+');r=a.parse_args()
    with external_output_lock(M/'附注抽取.lock'):run(r.names,r.fetch_limit)
