"""Replay filed, acceptance, header and date-change clocks, then collect dated dissemination indexes."""
import argparse
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta,timezone
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.error import URLError
from zoneinfo import ZoneInfo

import daily_indexes as indexes
from center import M,V,read,guard,check,now,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from fiscal_headers import location
from daily_late import OUT as LATE

SCRIPT=Path(__file__)
OUT=WORK/'反向日期四项复核'/sha(SCRIPT)[:16]
NY=ZoneInfo('America/New_York')
POLICY=dict(indexes.POLICY,目标='逐一核对原登记、接收、日期变动、头部标记四种日期，与各日公开索引分开记录。',
 范围='全体时间相反的申报。查四项原始日期以及接收后五个自然日内下一份已列名的每日索引。五天无目录单列。',
 输入='6z.8 全部申报头、下载来源、调查任务，及各季度历史日索引目录。只获取未有的原件。',
 输出='逐件保留申报主体顺序、表单与报告期、接收秒、四种日期、原件摘要、相关目录、实际索引和缺口。',
 判断规则='原始时钟按纽约时区核对秒值和夏令时。接收次日索引仅用来找推迟发布线索。头部和变动日均不等于首次公开。',
 独立验收='按 FILER 区块逐一核对主体。逐件双向 UTC 及纽约当地时钟转换。按清单计数和原件哈希对账。',
 完成条件='按申报、观察、原件、日期索引和次日各自核对分母。无原件、无索引和时区争议继续限制使用。')

def stamp(s):
    return datetime.strptime(s,'%Y%m%d').date().isoformat()

def header(job,receipt):
    key=job['cik']+'-'+job['acc']
    f=LATE/'逐份'/(key+'.json')
    check(sha(f)==receipt['records'][key] and read(f)['rule']==receipt['rule'],'individual receipt')
    r=read(f)['result']
    base,meta,url=location(job)
    info=read(meta)
    check(info['status']==200 and url==info['url'] and sha(base)==info['sha256']==r['file'] and
         info['bytes']==base.stat().st_size and sha(meta)==r['meta'] and str(base)==r['path'],'source')
    raw=base.read_bytes().decode('latin1')
    first=raw.splitlines()[0]
    check(first.startswith('<SEC-HEADER>'+job['acc']+'.hdr.sgml'),'accession in title')
    def tokens(tag,body=raw):
        return [s.splitlines()[0].strip() for s in body.split('<'+tag+'>')[1:]]
    def pick(tag):
        v,=tokens(tag)
        return v
    owners=[]
    for block in raw.split('<FILER>')[1:]:
        block,end,_=block.partition('</FILER>')
        cik,=tokens('CIK',block)
        check(end and re.fullmatch(r'\d{10}',cik),'filer details')
        owners.append(cik)
    check(job['cik'] in owners and owners==r['cik'] and pick('ACCESSION-NUMBER')==job['acc'] and
          pick('TYPE')==job['form'] and stamp(pick('PERIOD'))==job['period_end'] and
          stamp(pick('FILING-DATE'))==job['day_key'],'identity')
    clock=datetime.strptime(pick('ACCEPTANCE-DATETIME'),'%Y%m%d%H%M%S')
    utc=clock.replace(tzinfo=NY).astimezone(timezone.utc)
    check(clock.replace(tzinfo=NY,fold=1).astimezone(timezone.utc)==utc and
          utc.astimezone(NY).replace(tzinfo=None)==clock and datetime.fromisoformat(job['accepted_utc'])==utc,'clock')
    days=job['observations']
    day=clock.date().isoformat()
    check(sorted(set(days))==days and job['day_key']<=days[0]<=days[-1]<day and r['status']=='LATER_ACCEPTANCE','dates')
    changed=tokens('DATE-OF-FILING-DATE-CHANGE')
    check(len(changed)<=1,'change dates')
    return dict(acc=job['acc'],cik=job['cik'],form=job['form'],period=job['period_end'],owners=owners,
        role='SINGLE' if len(owners)==1 else 'JOINT_FIRST' if owners[0]==job['cik'] else 'JOINT_OTHER',
        dates=dict(filed=job['day_key'],accepted=day,changed=stamp(changed[0]) if changed else None,
                   header=stamp(first.rsplit(':',1)[1].strip())),
        local=clock.isoformat(),utc=utc.isoformat(),lag=(clock.date()-date.fromisoformat(job['day_key'])).days,
        rows=len(days),study=job['research'],eligible=False)

def configuration():
    manifest=LATE/'范围.json'
    cfg=read(manifest)
    completed,=[p for p in LATE.glob('时点回查-*.json') if not read(p)['waiting']]
    rec=read(completed)
    check(sha(manifest)==rec['rule'] and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE
          and cfg['program']==sha(SCRIPT.with_name('daily_late.py')),'frozen input')
    jobs=cfg['jobs']
    rows={j['acc']:header(j,rec) for j in jobs}
    check(len(rec['records'])==len(rows)==len(jobs) and sum(r['rows'] for r in rows.values())==sum(rec['observations'].values())
        and sum(r['study'] for r in rows.values())==sum(rec['research'].values()),'coverage')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),loader=sha(Path(indexes.__file__)),policy=POLICY,
        binding=sha(manifest),summary=str(completed),digest=sha(completed),counts=dict(Counter(r['role'] for r in rows.values())),
        cases=rows,eligible=False)

def plus(day,n):
    return (date.fromisoformat(day)+timedelta(days=n)).isoformat()

def shortlist(day,data):
    dt=date.fromisoformat(day)
    names={f['name'] for f in data['directory']['item']}
    check(len(names)==len(data['directory']['item']) and any(n.startswith('master.') for n in names),'directory')
    hits=[n for n in names if n in {'master.'+dt.strftime(k)+'.idx'+suffix
           for k in ('%Y%m%d','%m%d%y') for suffix in ('','.gz')}]
    check(len(hits)<=1,'ambiguous index')
    return indexes.quarter(day)+'/'+hits[0] if hits else None

def run(budget):
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=configuration()
    rule=save_new(OUT/'原始时序.json',cfg)
    failures={}
    links={}
    days={}
    tries=0
    def get(key):
        nonlocal tries
        if key in links:
            return True
        if key in failures:
            return False
        if not indexes.path(key).exists():
            if tries>=budget:
                return False
            tries+=1
            try:
                indexes.download(key)
            except (URLError,TimeoutError,ConnectionError) as err:
                code=getattr(err,'code',None)
                retry=getattr(err,'headers',{}).get('Retry-After')
                f=OUT/('失败-'+str(time.time_ns())+'.json')
                failures[key]=save_new(f,dict(rule=rule,name=key,code=code,retry=retry,error=type(err).__name__,at=now()))
                if code in (401,403,429) or retry or len(failures)>=3:
                    raise
                return False
        links[key]=indexes.check_file(key)
        return True
    def resolve(day):
        if day not in days:
            catalog=indexes.quarter(day)+'/index.json'
            status='NO_CATALOG'
            name=None
            if get(catalog):
                name=shortlist(day,read(indexes.path(catalog)))
                status=('CACHED' if get(name) else 'NOT_ACQUIRED') if name else 'UNLISTED'
            days[day]=dict(catalog=catalog,source=name,state=status)
        return days[day]['state']
    neighbors={}
    for acc,row in sorted(cfg['cases'].items(),key=lambda x:(-x[1]['rows'],x[0])):
        for day in row['dates'].values():
            if day:
                resolve(day)
        probe=[]
        for n in range(1,6):
            day=plus(row['dates']['accepted'],n)
            probe.append(day)
            if resolve(day)!='UNLISTED':
                break
        neighbors[acc]=probe
    check(cfg['program']==sha(SCRIPT) and sha(Path(indexes.__file__))==cfg['loader'],'code drift')
    summary=dict(rule=rule,days=days,probes=neighbors,links=links,
            counts=dict(Counter(r['state'] for r in days.values())),eligible=False)
    key=hashlib.sha256(json.dumps(summary,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('日期覆盖-'+key+'.json'),summary),cfg['counts'],summary['counts'],len(links),tries,failures)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):
        run(p.parse_args().fetch_limit)
