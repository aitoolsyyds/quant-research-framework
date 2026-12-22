"""Freeze the SEC investment company series and class directory without overwriting prior snapshots."""
import argparse,os,re,time
from datetime import datetime
from pathlib import Path
from html import unescape
from urllib.error import HTTPError,URLError
from urllib.request import build_opener,Request
from center import M,V,Probe,guard,check,now,sha,read,external_output_lock
from form13_sources import ROOT,HOST,receipt
from governance import WORK,RULE,PLAN
from evidence import save_new

SCRIPT=Path(__file__)
RAW=ROOT/'基金系列与份额类别'
OUT=WORK/'基金监管来源'/sha(SCRIPT)[:16]
URL=HOST+'/data-research/sec-markets-data/investment-company-series-class-information'
INDEX=RAW/'目录.html'
def get(f,url,request):
    check(url==URL or (re.fullmatch(r'https://www\.sec\.gov/[\w./%()\-]+[.](xml|csv)',url,re.I)
           and '..' not in url),'来源网址 '+url)
    guard(f,3<<30)
    temp=f.with_name(f.name+'.part')
    meta=f.with_name(f.name+'.json')
    if not f.exists() and meta.exists():
        check(temp.is_file() and read(meta)['url']==url and sha(temp)==read(meta)['sha256'],'临时文件')
        temp.rename(f)
    if not f.exists():
        if not request:return None
        time.sleep(1.3)
        req=Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
        with build_opener(Probe()).open(req,timeout=65) as resp:
            check(resp.status==200 and resp.geturl()==url,'SEC 响应')
            size=resp.headers.get('Content-Length')
            data=resp.read(48<<20)
            check(10000<len(data)<48<<20 and (not size or len(data)==int(size)),'下载长度')
            if f==INDEX:
                check(b'Investment Company Series and Class Information' in data and b'Class Ticker' in data,'名录')
            else:
                check(len(data)>1000000 and b'<html' not in data[:2048].lower(),'文件内容')
            with temp.open('wb') as stream:
                stream.write(data);stream.flush();os.fsync(stream.fileno())
            save_new(meta,dict(at=now(),url=url,sha256=sha(temp),bytes=len(data),http=resp.status,length=size,
                modified=resp.headers.get('Last-Modified'),type=resp.headers.get('Content-Type')))
            guard(f)
            temp.rename(f)
    return receipt(f,url)

def discover():
    page=INDEX.read_text()
    jobs={}
    for row in re.findall(r'<tr\b[^>]*>.*?</tr>',page,re.S|re.I):
        if not re.search(r'\.(csv|xml)"',row,re.I):continue
        match=re.search(r'<a[^>]+href="([^"]+\.(csv|xml))"[^>]*>\s*(20\d\d)\s*</a>',row,re.I)
        check(match,'SEC 名录结构变化')
        path,ext,year=match.groups()
        name=year+'.'+ext.lower()
        stamp=re.search(r'Updated\s+(\d+/\d+/\d+)',row,re.I)
        day=None
        if stamp:
            d=stamp[1]
            day=datetime.strptime(d,'%m/%d/%Y' if len(d.split('/')[-1])==4 else '%m/%d/%y').date().isoformat()
            check(day[:4]==year,'名录标注年份')
        check(name not in jobs,'重复来源')
        jobs[name]=dict(url=path if path.startswith(HOST) else HOST+path,day=day)
    check(set(jobs)=={str(y)+e for y in range(2010,2027) for e in ('.xml','.csv')},'名录范围变更')
    return jobs

def run(limit):
    guard(RAW,3<<30)
    RAW.mkdir(parents=True,exist_ok=True)
    OUT.mkdir(parents=True,exist_ok=True)
    page=get(INDEX,URL,limit>0)
    check(page and 0<=limit<=34,'目录或请求数')
    jobs=discover()
    binding=save_new(OUT/'清单.json',dict(version=RULE,snapshot=V,program=sha(SCRIPT),plan=sha(PLAN),
        page=page,jobs=jobs,eligible=False,scope='SEC 名录快照是注册身份线索。不能证明已上市、交易、历史可得或连续有效。'))
    left=limit
    result={}
    for k,v in sorted(jobs.items(),key=lambda t:(t[0][:4],t[0].endswith('csv')),reverse=True):
        f=RAW/k
        fresh=not f.exists()
        try:
            r=get(f,v['url'],left>0)
        except (URLError,TimeoutError,ConnectionError) as err:
            left-=1
            code=getattr(err,'code',None)
            delay=err.headers.get('Retry-After') if isinstance(err,HTTPError) else None
            info=dict(at=now(),file=k,http=code,retry_after=delay,reason=type(err).__name__)
            save_new(OUT/('请求异常-'+str(time.time_ns())+'.json'),info)
            print(info,flush=True)
            if delay or code in (401,403,429,503):raise
            continue
        if not r:continue
        if fresh:
            print(k,r['bytes'],flush=True)
            left-=1
        result[k]=r['sha256']
    print('已读回',len(result),len(jobs))
    if result.keys()==jobs.keys():
        print(save_new(OUT/'原件.json',dict(binding=binding,files=result,eligible=False)))
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    args=parser.parse_args()
    with external_output_lock(M/'机构持仓取证.lock'):run(args.fetch_limit)
