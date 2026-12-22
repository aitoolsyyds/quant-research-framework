"""Read SEC daily master files for suspect registration dates and retain their exact coverage."""
import argparse
from collections import Counter
from datetime import date
import hashlib
import gzip
import json
from pathlib import Path
import re
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request,urlopen

from center import M,V,guard,check,sha,now,external_output_lock,read
from evidence import save_new
from governance import WORK,PLAN,RULE
from daily_late import OUT as LATE, POLICY as PRIOR
from event_quarter import BASE
from sec_snapshot import HEADERS

SCRIPT=Path(__file__)
OUT=WORK/'历史申报日索引'/sha(SCRIPT)[:16]
ROOT=BASE/'daily-index'
URL='https://www.sec.gov/Archives/edgar/daily-index/'
POLICY=dict(PRIOR,目标='从历史每日索引复核晚接收报表是否在原登记日已有其他申报号。',
    范围='AFTER_DAY 涉及的全部原登记日期。保留休市、无目录记录、早期压缩格式和无法下载。',
    输入='6z.8 冻结异常清单，SEC 每季度每日目录和逐日 master 索引。',
    输出='逐季原始目录、逐日原始索引、SHA、服务端版本、获取记录、缺失分类及原始定位。',
    判断规则='只取目录列明的原日 master。逐日索引是历史线索。修订可能影响当前索引，同一 CIK 和表单不足以证明期间、金额或当时可用。',
    核验依据='https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data ，核对原日期、目录名、字节、索引行与原件。',
    失败恢复='默认离线。限流、拒绝或要求等待即停止联网。失败逐件保留，不覆盖已核件。只预算补缺。',
    完成条件='每个原登记日有已核原件或明确缺口。不得将无索引当作未申报。')

def quarter(day):
    t=date.fromisoformat(day)
    return f'{t.year}/QTR{(t.month-1)//3+1}'

def path(name):
    check(re.fullmatch(r'\d{4}/QTR[1-4]/(index\.json|master\.\d{6,8}\.idx(?:\.gz)?)',name),'index path')
    return ROOT/name

def receipt(name):
    return path(name).with_name(path(name).name+'.source.json')

def check_file(name):
    p=path(name)
    ref=receipt(name)
    meta=read(ref)
    check(meta['url']==URL+name and meta['status']==200 and meta['bytes']==p.stat().st_size and
          sha(p)==meta['sha256'],'changed '+name)
    return sha(ref)

def download(name):
    file=path(name)
    guard(file,3<<30)
    check(not file.exists() and not receipt(name).exists(),'unexpected partial')
    file.parent.mkdir(parents=True,exist_ok=True)
    time.sleep(1.2)
    with urlopen(Request(URL+name,headers=HEADERS),timeout=40) as resp:
        buf=resp.read(32<<20)
        check(resp.status==200 and resp.geturl()==URL+name and 100<len(buf)<32<<20 and
            (not resp.headers.get('Content-Length') or int(resp.headers['Content-Length'])==len(buf)),'length/url')
        meta=dict(sha256=hashlib.sha256(buf).hexdigest(),url=resp.geturl(),at=now(),status=resp.status,
                  bytes=len(buf),modified=resp.headers.get('Last-Modified'),etag=resp.headers.get('ETag'))
    if name.endswith('.json'):
        check(json.loads(buf)['directory']['item'],'directory')
    else:
        plain=gzip.decompress(buf) if name.endswith('.gz') else buf
        cols=[b'CIK',b'Company Name',b'Form Type',b'Date Filed',b'File Name']
        check(sum([k.strip() for k in row.split(b'|')]==cols for row in plain[:4096].splitlines())==1,
              'daily index')
    with tempfile.TemporaryDirectory(dir=file.parent) as tmp:
        dest=Path(tmp)/file.name
        dest.write_bytes(buf)
        check(sha(dest)==meta['sha256'],'bytes')
        guard(file,3<<30)
        save_new(receipt(name),meta)
        dest.rename(file)

def scope():
    f=LATE/'范围.json'
    cfg=read(f)
    check(cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['program']==sha(SCRIPT.with_name('daily_late.py')),'population')
    jobs=cfg['jobs']
    days=sorted({x['day_key'] for x in jobs})
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,parent=sha(f),policy=POLICY,program=sha(SCRIPT),
        days=days,priority=sorted({days[0],days[-1],jobs[0]['day_key'],max(days,key=Counter(x['day_key'] for x in jobs).get)}),
        filings=len(jobs),observations=sum(len(x['observations']) for x in jobs))

def run(budget):
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    config=scope()
    binding=save_new(OUT/'范围.json',config)
    done={}
    errors={}
    attempted=0
    def acquire(name):
        nonlocal attempted
        if name in done:
            return True
        if name in errors:
            return False
        if not path(name).exists():
            if attempted>=budget:
                return False
            attempted+=1
            try:
                download(name)
            except (URLError,ConnectionError,TimeoutError) as ex:
                code=getattr(ex,'code',None)
                wait=getattr(ex,'headers',{}).get('Retry-After')
                f=OUT/('失败-'+str(time.time_ns())+'.json')
                errors[name]=save_new(f,dict(source=name,rule=binding,code=code,retry=wait,at=now(),error=type(ex).__name__))
                if wait or code in (401,403,429) or len(errors)>=3:
                    raise
                return False
        done[name]=check_file(name)
        return True
    days={}
    for day in dict.fromkeys(config['priority']+config['days']):
        q=quarter(day)
        catalog=q+'/index.json'
        if not acquire(catalog):
            days[day]=dict(state='NO_CATALOG',source=catalog)
            continue
        items=read(path(catalog))['directory']['item']
        names=[i['name'] for i in items]
        check(names and len(names)==len(set(names)),'names')
        dt=date.fromisoformat(day)
        accepted=[dt.strftime(fmt) for fmt in ('%Y%m%d','%m%d%y')]
        matches=[n for n in names if any(n in ('master.'+k+'.idx','master.'+k+'.idx.gz') for k in accepted)]
        if not matches:
            days[day]=dict(state='UNLISTED',source=catalog,examples=[n for n in names if n.startswith('master.')][:2])
            continue
        check(len(matches)==1,'multiple versions')
        name=q+'/'+matches[0]
        days[day]=dict(state='CACHED' if acquire(name) else 'NOT_ACQUIRED',source=name)
    check(sha(SCRIPT)==config['program'] and sorted(days)==config['days'],'scope drift')
    item=dict(binding=binding,days=days,sources=done,counts=dict(Counter(v['state'] for v in days.values())),eligible=False)
    key=hashlib.sha256(json.dumps(item,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('日索引-'+key+'.json'),item),item['counts'],len(done),attempted,errors,
        [(day,days[day]) for day in config['priority']])

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):
        run(parser.parse_args().fetch_limit)
