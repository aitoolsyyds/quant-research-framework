"""Freeze the public SEC 13(f) securities directories on the verified research volume."""
import argparse,os,re,time
from urllib.error import HTTPError,URLError
from pathlib import Path
from urllib.request import Request,build_opener
from center import M,V,Probe,guard,check,sha,read,now,external_output_lock
from form13_sources import ROOT,HOST,receipt
from evidence import save_new
from governance import WORK,RULE,PLAN

SCRIPT=Path(__file__)
RAW=ROOT/'申报证券清单'
INDEX=HOST+'/rules-regulations/staff-guidance/official-list-section-13f-securities'
OUT=WORK/'可申报证券来源'/sha(SCRIPT)[:16]
RIGHTS='仅用于本地交叉核查。禁止自动分发 CUSIP 及描述或对外、云端发布。独立核对实际授权。'
def get(name,url,request):
    check(url==INDEX or re.fullmatch(r'https://www\.sec\.gov/(?:files|divisions/investment/13f)/[\w./-]+\.(txt|pdf)',url,re.I)
          and '..' not in url,'SEC target')
    path=RAW/name
    temp=path.with_name(name+'.part')
    meta=path.with_name(name+'.json')
    guard(path,2<<30)
    if not path.is_file() and meta.is_file():
        check(temp.is_file() and sha(temp)==read(meta)['sha256'] and read(meta)['url']==url,'partial')
        temp.rename(path)
    if not path.is_file():
        if not request:return None
        time.sleep(1.2)
        req=Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
        with build_opener(Probe()).open(req,timeout=50) as response:
            check(response.status==200 and response.geturl()==url,'HTTP')
            size=response.headers.get('Content-Length')
            data=response.read(32<<20)
            check(10000<len(data)<32<<20 and (not size or int(size)==len(data)),'length')
            if path.suffix=='.html':
                check(b'Official List of Section 13(f) Securities' in data and b'13flist' in data.lower(),'directory')
            elif path.suffix=='.pdf':
                check(data.startswith(b'%PDF-') and b'%%EOF' in data[-1024:],'PDF')
            else:
                check(b'<html' not in data.lower() and b'\x00' not in data,'text')
            with temp.open('wb') as stream:
                stream.write(data);stream.flush();os.fsync(stream.fileno())
            save_new(meta,dict(url=url,sha256=sha(temp),bytes=len(data),at=now(),rights=RIGHTS,
               modified=response.headers.get('Last-Modified'),length=size))
            guard(path)
            temp.rename(path)
    return receipt(path,url)
def links():
    page=(RAW/'目录.html').read_text()
    return re.findall(r'href="((?:https://www\.sec\.gov)?/(?:files|divisions/investment/13f)/[^"]+\.(?:txt|pdf))"',page,re.I)
def run(limit):
    guard(RAW,3<<30)
    RAW.mkdir(parents=True,exist_ok=True)
    check(0<=limit<=100,'request limit')
    directory=get('目录.html',INDEX,limit>0)
    check(directory,'missing page')
    paths=links()
    print('files',len(paths),paths[:6],flush=True)
    jobs={}
    for path in paths:
        m=re.search(r'/13flist(20\d\d)q([1234])(?:-txt)?\.(txt|pdf)$',path,re.I)
        if not m:continue
        year,q,ext=m.groups()
        if not '2013q2'<=year+'q'+q<='2026q3':continue
        key=year+'q'+q+'.'+ext.lower()
        url=path if path.startswith(HOST) else HOST+path
        check(key not in jobs or jobs[key]==url,'ambiguous')
        jobs[key]=url
    expected={f'{y}q{q}.{ext}' for y in range(2013,2027) for q in range(1,5) for ext in ('pdf','txt')
              if '2013q2'<=f'{y}q{q}'<='2026q3' and (ext=='pdf' or y>=2020)}
    missing=sorted(expected-set(jobs))
    check(missing==['2025q1.pdf'] and set(jobs)<=expected,'directory format or link changed')
    OUT.mkdir(parents=True,exist_ok=True)
    marker=save_new(OUT/'清单.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=RIGHTS,
        directory=directory['sha256'],urls=jobs,all_links=paths,missing=missing,eligible=False,
        notes='2025Q1 的 PDF 实际链接重复指向 2025Q4，禁止复用，单列缺件。使用 2025Q1 TXT 并独立核验。'))
    issued=0
    seen={}
    for key in sorted(jobs,key=lambda k:(k.endswith('.txt'),k),reverse=True):
        fresh=not (RAW/key).exists()
        try:
            record=get(key,jobs[key],issued<limit)
        except (URLError,TimeoutError,ConnectionError) as err:
            issued+=1
            code=getattr(err,'code',None)
            delay=err.headers.get('Retry-After') if isinstance(err,HTTPError) else None
            log=dict(at=now(),key=key,http=code,reason=type(err).__name__,retry_after=delay)
            save_new(OUT/('失败-'+str(time.time_ns())+'.json'),log)
            print(log,flush=True)
            if delay or code in (401,403,429,503):raise
            continue
        if not record:continue
        if fresh:issued+=1
        seen[key]=record['sha256']
        if fresh:print(key,record['bytes'],flush=True)
    print('available',len(seen),'jobs',len(jobs))
    if len(seen)==len(jobs):
        print(save_new(OUT/'本批来源.json',dict(binding=marker,files=seen,eligible=False)))
if __name__=='__main__':
    command=argparse.ArgumentParser()
    command.add_argument('--fetch-limit',type=int,default=0)
    args=command.parse_args()
    with external_output_lock(M/'机构持仓取证.lock'):run(args.fetch_limit)
