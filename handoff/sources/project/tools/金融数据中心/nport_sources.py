"""Retrieve versioned public N-PORT evidence for identity cross-checks only."""
from pathlib import Path
from urllib.request import Request,build_opener
from urllib.error import HTTPError,URLError
from http.client import IncompleteRead
from zipfile import ZipFile,BadZipFile
import argparse,time,re,os,hashlib
from center import O,M,V,check,guard,sha,read,now,external_output_lock,Probe
from governance import PLAN,RULE,WORK
from evidence import save_new
from form13_sources import receipt,HOST
SCRIPT=Path(__file__)
ROOT=O/'01_原始数据源/SEC/机构持仓'/V/'NPORT'
OUT=WORK/'基金持仓来源'/sha(SCRIPT)[:16]
CATALOG=HOST+'/data-research/sec-markets-data/form-n-port-data-sets'
GUIDE=HOST+'/files/nport_readme.pdf'
def inspect(f,ext):
    if ext=='.html':
        check('Form N-PORT Data Sets' in f.read_text() and 'nport_readme.pdf' in f.read_text(),'目录')
        return {}
    if ext=='.pdf':
        check(f.read_bytes().startswith(b'%PDF-') and b'%%EOF' in f.read_bytes()[-2048:],'说明')
        return {}
    with ZipFile(f) as z:
        files=z.infolist()
        names=[Path(h.filename).name.upper() for h in files]
        check(len(set(names))==len(files) and all('..' not in h.filename for h in files)
              and sum(h.file_size for h in files)<20<<30,'压缩包结构')
        check({'FUND_REPORTED_HOLDING.TSV','SUBMISSION.TSV','IDENTIFIERS.TSV'}<=set(names),'关键表 '+str(names[:15]))
        check(z.testzip() is None,'CRC')
        return {h.filename:dict(bytes=h.file_size,crc=h.CRC) for h in files}
def get(name,url,fetch):
    f=ROOT/name;meta=ROOT/(name+'.json');tmp=ROOT/(name+'.part')
    guard(f,5<<30)
    if meta.is_file():
        if not f.exists() and tmp.exists() and sha(tmp)==read(meta)['sha256']:tmp.rename(f)
        return receipt(f,url)
    check(not f.exists() and (url in {CATALOG,GUIDE} or re.fullmatch(r'https://www\.sec\.gov/files/[\w./-]+\.zip',url,re.I)
          and '..' not in url),'非名录来源')
    if not fetch:return None
    time.sleep(1.25)
    req=Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
    try:
        with build_opener(Probe()).open(req,timeout=110) as r:
            check(r.status==200 and r.geturl()==url,'回应')
            length=r.headers.get('Content-Length')
            digest=hashlib.sha256()
            with tmp.open('wb') as stream:
                while data:=r.read(1<<20):
                    stream.write(data)
                    digest.update(data)
                    check(stream.tell()<1<<30,'大小异常')
                    if stream.tell()%(32<<20)==0:guard(tmp,5<<30)
                stream.flush()
                os.fsync(stream.fileno())
            size=tmp.stat().st_size
            check(size>10000 and (not length or int(length)==size),'长度')
            m=dict(url=url,at=now(),program=sha(SCRIPT),bytes=size,sha256=digest.hexdigest(),length=length,
                   modified=r.headers.get('Last-Modified'),http=r.status)
        m['structure']=inspect(tmp,f.suffix)
        guard(tmp)
        check(sha(tmp)==m['sha256'],'原件')
        save_new(meta,m)
        tmp.rename(f)
        print(name,m['bytes'],m['sha256'],flush=True)
        return receipt(f,url)
    except (HTTPError,URLError,IncompleteRead,TimeoutError,ConnectionError,BadZipFile,ValueError) as ex:
        log=dict(at=now(),name=name,code=getattr(ex,'code',None),error=type(ex).__name__,
            retry_after=ex.headers.get('Retry-After') if isinstance(ex,HTTPError) else None)
        save_new(OUT/('异常-'+str(time.time_ns())+'.json'),log)
        raise
def index():
    links=re.findall(r'href="((?:https://www\.sec\.gov)?/files/[^"]+\.zip)"',(ROOT/'directory.html').read_text(),re.I)
    jobs={}
    for l in links:
        m=re.search(r'(20\d\d)[-_]?q([1-4])',l,re.I)
        check(m and 'n-port' in l.lower().replace('nport','n-port'),'未知目录行 '+l)
        k=m[1]+'q'+m[2]
        check(k not in jobs,'重复')
        jobs[k]=l if l.startswith(HOST) else HOST+l
    check(jobs and '2026q3' in jobs,'目录不全')
    return jobs
def run(keys,fetch):
    guard(ROOT,6<<30)
    ROOT.mkdir(exist_ok=True,parents=True)
    OUT.mkdir(exist_ok=True,parents=True)
    page=get('directory.html',CATALOG,fetch)
    guide=get('guide.pdf',GUIDE,fetch)
    check(page and guide,'缺原始名录')
    links=index()
    mark=save_new(OUT/'来源.json',dict(script=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
        directory=page['sha256'],guide=guide['sha256'],jobs=links,eligible=False,
        scope='仅作内部核查，申报批次、持仓报告期、申报日期和实际可用时刻独立。不得自动外发或将代码提示视为身份证明。'))
    print('公开批次',len(links),min(links),max(links),flush=True)
    for key in keys:
        check(key in links,'批次不存在')
        rec=get(key+'.zip',links[key],fetch)
        check(rec,'尚未下载')
        print(key,save_new(OUT/(key+'.json'),dict(binding=mark,record=sha(ROOT/(key+'.zip.json')),source=rec['sha256'],eligible=False)),flush=True)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('keys',nargs='*')
    parser.add_argument('--fetch',action='store_true')
    args=parser.parse_args()
    with external_output_lock(M/'机构持仓取证.lock'):run(args.keys,args.fetch)
