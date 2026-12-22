"""Validate the alternate SEC complete submission ZIP from the issuer's EDGAR index."""
from pathlib import Path
import os,time,hashlib,zipfile,re,argparse
from urllib.request import Request,urlopen
from center import guard,read,sha,M,V,check,now,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE
from filing_family_exhibits import BOUND,OUT as EXHIBITS,RAW,fetch,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'申报替代完整压缩包'/sha(SCRIPT)[:16]
K='0000064996-15-000028'
NOTE=EXHIBITS/(K+'.json')
PROOF=OUT/'原件校验.json'
POLICY=dict(BASE,范围='SEC 官方目录列示的 13 份文件和完整 ZIP。单独保留 TXT 获取缺口。',判断规则='同一官方目录列明 ZIP 地址和字节数。ZIP 禁止解包写入文件系统。逐成员校验 CRC、名称、长度及哈希，与分件另行核对。')
def run(online):
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(BOUND);note=read(NOTE);p=Path(note['index'])
    check(sha(NOTE)=='cc7b7a867f2d372ef9d2fb3cd55b1b6dd1609ba18b9dff2bb42c6038624d8c41'
      and note['binding']==sha(BOUND) and cfg['plan']==sha(PLAN) and sha(p)==note['digest']
      and p.name==K+'-index.htm','来源')
    _,txt=fetch(str(p.relative_to(RAW)))
    f=p.with_name(K+'.zip');rel='/Archives/edgar/data/'+str(f.relative_to(RAW));url='https://www.sec.gov'+rel
    check('href="'+rel+'"' in p.read_text() and 'Documents 13 Period of Report 2015-06-30' in txt,'索引链接')
    size=int(re.search(r'Complete submission files archive '+re.escape(f.name)+r' (\d+)',txt)[1])
    members={n:(kind,int(length)) for n,kind,length in re.findall(r' (mcy-[\w.-]+) (10-Q|EX-[\w.]+) (\d+)',txt)}
    check(size==1085369 and len(members)==13,'索引分母')
    partial=f.with_suffix('.zip.part');meta=f.with_suffix('.zip.json')
    if not f.exists():
        check(online and not any(x.exists() for x in (meta,partial,OUT/'失败.json')),'需核有无断点及联网选项')
        time.sleep(1.2)
        try:
            with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as res:
                data=res.read(size+1)
                check(res.status==200 and res.geturl()==url and len(data)==size and data.startswith(b'PK\x03\x04'),'下载')
            with partial.open('xb') as w:w.write(data);w.flush();os.fsync(w.fileno())
            check(sha(partial)==hashlib.sha256(data).hexdigest() and not f.exists(),'存盘')
            with zipfile.ZipFile(partial) as z:check(z.testzip() is None and len(z.infolist())==13 and set(z.namelist())==members.keys(),'目录或压缩')
            save_new(meta,dict(at=now(),url=url,bytes=size,sha256=sha(partial),index=sha(p),program=sha(SCRIPT)))
            partial.rename(f)
        except Exception as e:
            save_new(OUT/'失败.json',dict(at=now(),reason=type(e).__name__,code=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After'),index=sha(p)))
            raise
    check(sha(f)==read(meta)['sha256'] and f.stat().st_size==size and read(meta)['url']==url,'归档')
    checks={}
    with zipfile.ZipFile(f) as z:
        check(z.testzip() is None and len(z.infolist())==13 and set(z.namelist())==members.keys(),'成员')
        for name,(kind,length) in members.items():
            data=z.read(name);digest=hashlib.sha256(data).hexdigest()
            ref=note['files'].get(str(p.with_name(name)))
            checks[name]=dict(kind=kind,size=length,actual=len(data),digest=digest,crc=z.getinfo(name).CRC,
                 identical=None if ref is None else digest==ref['digest']==sha(p.with_name(name)))
    doc=dict(policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),source=sha(NOTE),path=str(f),digest=sha(f),metadata=sha(meta),
             members=checks,txt=False,eligible=False)
    print(save_new(PROOF,doc),[(k,v['size'],v['actual'],v['identical']) for k,v in checks.items() if v['size']!=v['actual'] or v['identical'] is not None])
    check(read(PROOF)==doc,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'机构持仓取证.lock'):run(p.parse_args().fetch)
