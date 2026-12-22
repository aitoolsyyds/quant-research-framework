"""Fetch the small original EDGAR headers for the disputed annual and quarterly statements, with explicit gaps."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import tempfile
import time
from urllib.error import HTTPError,URLError
from urllib.request import Request,urlopen
from zoneinfo import ZoneInfo

from center import V,M,check,guard,external_output_lock,read,sha,now
from evidence import save_new
from governance import PLAN,WORK,RULE
from normalize import connect
from form13_direct import RAW
from sec_snapshot import HEADERS
from sec_clock_replay import OUT as CLOCK
from sec_clock_controls import OUT as COUNTER
from sec_clock import POLICY

SCRIPT=Path(__file__)
OUT=WORK/'财报时点逐件取证'/sha(SCRIPT)[:16]
FORMS=('10-Q','10-Q/A','10-K','10-K/A')
NY=ZoneInfo('America/New_York')
GUIDE=dict(POLICY)
GUIDE.update({
'目标':'逐项查证跨版本年度及季度申报接收时间差异，保留修订、早期无时分秒和同号多主体。',
'范围':'前序两版时点冲突中旧版或新版为 10-K、10-Q 及修订的全体主体与申报号。',
'输入':'已隔离的原始键、SEC-HEADER 和 IMS-HEADER 原件、时间头和来源回执。',
'输出':'逐件原件摘要、原始登记日和期间、原始接收时刻、两版的纽约当地时间对照及状态。',
'判断规则':'先对齐申报号、主体、表单和日期。纽约时区假设逐条按秒复核。缺接收头时禁止补零点。',
'容差':'标识、登记日期及头部秒值零差异。无时区或夏令时歧义暂不决定。',
'核验依据':'https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data 的原始 SGML 头，SEC 表单来源同源。',
'独立验收':'读取实际字节、重新解析原字段；用新旧两版、无时刻、错主体、跨日和修订检查。另对照本地财报包。',
'修复边界':'SGML 头部对照不等于当时可下载证明；不修改原报、时间戳或任何使用资格。',
'失败恢复':'单件落盘、逐件校验、仅补缺档。404 和有原件但字段异常分别保留，拒绝或限流即停止取件。'})
def targets():
    proof=CLOCK/'时点核验.json'
    prior=COUNTER/'时区反例.json'
    check(read(prior)['proof']==sha(proof) and read(prior)['plan']==sha(PLAN),'time receipts')
    ref=CLOCK/'隔离/回读.json'
    f=ref.parent/'接收时点冲突.parquet'
    check(sha(ref)==read(proof)['table'] and sha(f)==read(ref)['table'],'target list')
    with connect() as db:
        rows=db.execute("""select cik,accession,form_old,form_new,filed_old,filed_new,stamp_old,stamp_new
             from read_parquet(?) where form_old in ? or form_new in ? order by
             (filed_old between '2015-01-01' and '2025-12-31') desc, filed_old desc,cik,accession""",
             [str(f),list(FORMS),list(FORMS)]).fetchall()
    check(len(rows)==len(set((x[0],x[1]) for x in rows))==read(proof)['summary']['annual_quarterly'],'time population')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),proof=sha(proof),prior=sha(prior),policy=GUIDE,
           jobs=[dict(zip('cik acc form_old form_new filed_old filed_new old new'.split(),row)) for row in rows])

def location(item):
    c,a=item['cik'],item['acc']
    check(re.fullmatch(r'\d{10}',c) and re.fullmatch(r'\d{10}-\d{2}-\d{6}',a),'identity')
    relative=str(int(c))+'/'+a.replace('-','')+'/'+a+'.hdr.sgml'
    path=RAW/relative
    return path,Path(str(path)+'.json'),'https://www.sec.gov/Archives/edgar/data/'+relative

def fetch(item):
    path,pointer,url=location(item)
    guard(path,3<<30)
    check(not path.exists() and not pointer.exists(),'inspect orphaned receipt')
    path.parent.mkdir(parents=True,exist_ok=True)
    time.sleep(.55)
    with urlopen(Request(url,headers=HEADERS),timeout=35) as r:
        body=r.read(2000000)
        check(r.status==200 and r.geturl()==url and len(body)<2000000 and
            item['acc'].encode() in body and re.search(br'<(SEC|IMS)-HEADER>',body,re.I) and
            re.search(br'</(SEC|IMS)-HEADER>',body,re.I),'invalid SGML')
        if r.headers.get('Content-Length'):
            check(len(body)==int(r.headers['Content-Length']),'short response')
    meta=dict(sha256=hashlib.sha256(body).hexdigest(),at=now(),url=url,bytes=len(body),status=200)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        f=Path(tmp)/path.name
        f.write_bytes(body)
        check(sha(f)==meta['sha256'],'bytes')
        save_new(pointer,meta)
        f.rename(path)

def classify(item,b):
    def field(name):
        a=re.findall(rb'(?im)^<'+name+br'>([^\r\n]*)',b)
        return [v.strip().decode('ascii') for v in a]
    acc=field(b'ACCESSION-NUMBER')
    days=field(b'FILING-DATE')
    forms=field(b'TYPE')
    ciks=field(b'CIK')
    clocks=field(b'ACCEPTANCE-DATETIME')
    matches=[]
    if (acc!=[item['acc']] or item['cik'] not in ciks or forms!=[item['form_old']] or
        item['form_old']!=item['form_new'] or item['filed_new']!=item['filed_old'] or
        days!=[item['filed_old'].replace('-','')]):
        status='KEY_REVIEW'
    elif not clocks:
        status='NO_CLOCK'
    elif len(clocks)!=1 or not re.fullmatch('[0-9]{14}',clocks[0]):
        status='FORMAT_REVIEW'
    else:
        wall=datetime.strptime(clocks[0],'%Y%m%d%H%M%S')
        if wall.replace(tzinfo=NY,fold=0).utcoffset()!=wall.replace(tzinfo=NY,fold=1).utcoffset():
            status='DST_REVIEW'
        else:
            for tag in ['old','new']:
                at=datetime.fromisoformat(item[tag])
                if at.tzinfo is not None and at.astimezone(NY).replace(tzinfo=None)==wall:
                    matches.append(tag)
            status=matches[0].upper()+'_NY' if len(matches)==1 else 'TIME_REVIEW'
    return dict(status=status,accession=acc,days=days,forms=forms,ciks=ciks,periods=field(b'PERIOD'),
         acceptance=clocks,header_type=field(b'SEC-HEADER') and 'SEC' or 'IMS',eligible=False,vendor_time=None)

def validate(item):
    path,pointer,url=location(item)
    data=path.read_bytes()
    meta=read(pointer)
    check(meta['url']==url and meta['status']==200 and hashlib.sha256(data).hexdigest()==meta['sha256']
       and len(data)==meta['bytes'],'original')
    return dict(file=meta['sha256'],metadata=sha(pointer),**classify(item,data))

def run(limit):
    guard(OUT,4<<30)
    jobs=OUT/'逐件'
    jobs.mkdir(parents=True,exist_ok=True)
    cfg=targets()
    h=save_new(OUT/'任务.json',cfg)
    processed={}
    counts=Counter()
    failed=0
    attempts=0
    for item in cfg['jobs']:
        name=item['cik']+'-'+item['acc']
        path,meta,url=location(item)
        record=jobs/(name+'.json')
        absent=OUT/(name+'-404.json')
        if absent.exists() and not path.exists():
            check(read(absent)['task']==item and read(absent)['manifest']==h,'missing task')
            counts['NOT_FOUND']+=1
            continue
        if not path.exists():
            check(not record.exists() and not meta.exists(),'missing stored item')
            if attempts>=limit:
                continue
            attempts+=1
            try:
                fetch(item)
            except (URLError,TimeoutError,ConnectionError,ValueError) as err:
                code=getattr(err,'code',None)
                retry=err.headers.get('Retry-After') if isinstance(err,HTTPError) else None
                failure=absent if code==404 else OUT/(name+'-failed-'+str(time.time_ns())+'.json')
                save_new(failure,dict(task=item,manifest=h,at=now(),error=type(err).__name__,status=code,retry=retry))
                failed+=int(code!=404)
                print(name,code,type(err).__name__,flush=True)
                if code in (401,403,429) or retry or failed>=3 or isinstance(err,ValueError):
                    raise
                if code==404:
                    counts['NOT_FOUND']+=1
                continue
        result=validate(item)
        check(sha(SCRIPT)==cfg['program'],'program drift')
        processed[name]=save_new(record,dict(task=item,manifest=h,**result))
        counts[result['status']]+=1
        if len(processed)%100==0:
            print(len(processed),dict(counts),flush=True)
    payload=dict(source=h,counts=dict(counts),coverage=len(processed),expected=len(cfg['jobs']),records=processed,
      unresolved=len(cfg['jobs'])-len(processed),eligible=False)
    tag=hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('实际覆盖-'+tag+'.json'),payload),len(processed),dict(counts),attempts,failed,flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'SEC财报头.lock'):
        run(parser.parse_args().fetch_limit)
