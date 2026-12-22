"""Retain monthly EDGAR RSS packages for the research inputs. No reconstruction of delivery time."""
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,timezone
from email.utils import parsedate_to_datetime
from xml.etree import ElementTree as ET
from urllib.request import Request,urlopen
from urllib.error import URLError
import os,re,sys,time
from center import M,V,guard,check,sha,read,now,external_output_lock
from governance import WORK,PLAN,RULE
from event_quarter import BASE
from evidence import save_new
from sec_snapshot import HEADERS
from research_gp_packages import REPORT as GP
from research_usage_coverage import SCOPE
from normalize import connect
ROOT=BASE/'monthly'
INDEX=ROOT/'index.json'
SOURCE=ROOT/'目录来源.json'
URL='https://www.sec.gov/Archives/edgar/monthly/'
SCRIPT=Path(__file__)
OUT=WORK/'V2.2月度披露归档'/sha(SCRIPT)[:16]
MANUAL=M/'现行执行手册.md'
PINS={INDEX:'aaa2c331689e5fc58b921b89b2c617789b640257f7f563e8c58224eeee3321b6',
    SOURCE:'7bb0575d301e6b4c7f2ba01b7386269d1c140246ec4816d64eb653107d6c9c32',
    GP:'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',
    SCOPE:'511f9abe7e8640d7e9b431a143c8bdbe16e552496f4729a2c50df977d9963d14',
    MANUAL:'a0b72ebb23535cd3a3df32acf41f1300e49b1181b5291333f94ea4ce8853d1be'}
def scope():
    pins={str(p):h for p,h in PINS.items()}
    meta=read(SOURCE)
    check(meta['url']==URL+'index.json' and meta['status']==200 and meta['sha256']==sha(INDEX)
        and meta['bytes']==INDEX.stat().st_size,'目录回执')
    name='输入与季包.parquet'
    p=GP.parent/name;pins[str(p)]=read(GP)['files'][name]
    check(all(sha(Path(k))==h for k,h in pins.items()),'任务输入')
    with connect() as db:
        months=dict(db.execute("select left(filed,7),count(*) from read_parquet(?) group by 1 order by 1",[str(p)]).fetchall())
    check(len(months)==153 and sum(months.values())==155999,'日期分母')
    idx={}
    for row in read(INDEX)['directory']['item']:
        f=row['name'];match=re.fullmatch(r'xbrlrss-(\d{4}-\d{2})\.(xml|rss)',f)
        if match and min(months)<=match[1]<=max(months):
            check(f==row['href'] and f not in idx and row['type']=='file','目录路径')
            idx[f]=row
    return dict(source=pins,snapshot=V,version=RULE,plan=sha(PLAN),manual=sha(MANUAL),script=sha(SCRIPT),months=months,
        files=idx,absent=sorted(set(months)-{v[8:15] for v in idx}),eligible=False,applied=False)
def files(name):
    check(re.fullmatch(r'xbrlrss-\d{4}-\d{2}\.(xml|rss)',name),'名称')
    p=ROOT/name
    return p,ROOT/(name+'.source.json')
def validate(name,row):
    p,r=files(name);s=read(r)
    check(s['sha256']==sha(p) and s['bytes']==p.stat().st_size and s['bytes']>1000 and s['status']==200 and
          s['url']==URL+name and s['directory']==row and s['index']==sha(INDEX) and s['items']>0,'原件变化 '+name)
    return s
def copy(name,row):
    p,r=files(name)
    guard(ROOT,5<<30)
    check(not r.exists(),'缺少原件')
    expected=int(row['size'].split()[0])
    with TemporaryDirectory(dir=ROOT) as tmp:
        dest=Path(tmp)/name
        if p.exists():
            check(not p.is_symlink(),'路径')
        time.sleep(1.25)
        with urlopen(Request(URL+name,headers=HEADERS),timeout=65) as res,dest.open('xb') as out:
            check(res.status==200 and res.geturl()==URL+name and res.getheader('Content-Encoding') in (None,'identity'),'HTTP')
            length=res.getheader('Content-Length')
            while True:
                chunk=res.read(1<<20)
                if not chunk:break
                out.write(chunk)
                check(out.tell()<256<<20,'长度')
            out.flush();os.fsync(out.fileno())
            size=out.tell()
            check((not length or size==int(length)) and size>1000,'未收齐')
            meta=dict(url=res.geturl(),index=sha(INDEX),directory=row,at=now(),status=res.status,
                bytes=size,modified=res.getheader('Last-Modified'),etag=res.getheader('ETag'),length=length)
        raw=dest.read_bytes()
        check(b'<!DOCTYPE' not in raw and b'<!ENTITY' not in raw and b'<rss' in raw[:4096],'RSS内容')
        items=0;channel={}
        for _,e in ET.iterparse(dest):
            if e.tag=='item':
                items+=1;e.clear()
            if e.tag=='channel':
                channel={k:e.findtext(k) for k in ['title','pubDate','lastBuildDate']}
        check(items and channel and abs(expected*1024-size)<=2048,'格式或目录长度 '+str((items,channel,size,expected)))
        meta.update(sha256=sha(dest),items=items,channel=channel)
        guard(ROOT,3<<30)
        if p.exists():check(sha(p)==meta['sha256'],'部分文件与重取不符')
        else:dest.rename(p)
        save_new(r,meta)
def run(names):
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    cfg=scope();binding=save_new(OUT/'范围.json',cfg)
    print('scope',len(cfg['files']),cfg['absent'],flush=True)
    for name in names:
        row=cfg['files'][name]
        p,r=files(name)
        if not r.exists():
            try:copy(name,row)
            except (URLError,OSError,TimeoutError,ValueError,ET.ParseError) as e:
                code=getattr(e,'code',None)
                info=dict(name=name,at=now(),code=code,reason=type(e).__name__,retry=getattr(e,'headers',{}).get('Retry-After'),binding=binding)
                print(info,save_new(OUT/('失败-'+str(time.time_ns())+'.json'),info),flush=True)
                raise
        s=validate(name,row)
        print(name,s['items'],s['modified'],s['channel'],flush=True)
if __name__=='__main__':
    with external_output_lock(M/'SEC月度披露索引.lock'):run(sys.argv[1:])
