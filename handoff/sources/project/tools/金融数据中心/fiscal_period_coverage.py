"""Reconcile all periodic-form clock shifts, including legacy forms and direct full-filing fallbacks."""
import argparse
from collections import Counter,defaultdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.error import URLError,HTTPError

from center import M,V,check,guard,external_output_lock,read,sha,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from fiscal_link import OUT as LINK
from fiscal_headers import OUT as FIRST,targets,location,validate,fetch,NY,GUIDE
from fiscal_header_check import judge
from form13_direct import RAW
from filing_history import fetch as original

SCRIPT=Path(__file__)
OUT=WORK/'定期申报时点补齐'/sha(SCRIPT)[:16]
POLICY=dict(GUIDE,目标='对所有历史定期表单的接收时间差异逐件取证，另补无法读取独立头文件的申报。',
 范围='全部周期性申报时点冲突，含境外、历史与过渡表单。原有 10-K、10-Q 及修订按原回执复用。',
 输入='两版登记索引和冲突定位、原件 SGML 头、SEC 完整申报及其接收时间头。',
 判断规则='已存头逐份复核。只补新表单。头文件网关故障时以完整申报原文核实。原始字段和两个版本精确到秒比较，缺原时刻一律 D 等待补证。',
 独立验收='复核两版成员、申报号、主体、类型、登记日、实际期间及秒值。双读 SGML 和完整原件，日期不合、无时间及不明确的时区另计。',
 失败恢复='逐件续作。既有队列取件期间不重复请求其头。限流或拒绝停止取件。重复网关失败或旧链接缺失时再查公开的同份完整申报。',
 完成条件='全部定期争议键均能单独定位到原件或明确缺口。覆盖率与时点可采信分开。')

def scope():
    proof=LINK/'回查/回读.json'
    loc=proof.parent/'争议定位.parquet'
    check(read(proof)['files'][loc.name]==sha(loc) and read(proof)['binding']==sha(LINK/'依据.json'),'positions')
    check(read(FIRST/'任务.json')==targets(),'original queue')
    jobs={(j['cik'],j['acc']):j for j in read(FIRST/'任务.json')['jobs']}
    out={}
    with connect() as d:
        q=d.execute("""select cik,accession,form_old,form_new,filed_old,filed_new,stamp_old,stamp_new,
             reportDate,old_report,primaryDocument from read_parquet(?) order by
             (filed_old between '2015-01-01' and '2025-12-31') desc,filed_old desc,cik,accession""",[str(loc)])
        for r in q.fetchall():
            item=dict(zip('cik acc form_old form_new filed_old filed_new old new'.split(),r[:8]))
            ident=r[0]+'-'+r[1]
            check(ident not in out and r[8]==r[9] and r[8],'period or duplicate')
            first=tuple(r[:2]) in jobs
            if first:
                check(jobs.pop(tuple(r[:2]))==item,'prior target')
            out[ident]=dict(job=item,first=first,period=r[8],document=r[10])
    check(not jobs and len(out)==read(proof)['stats']['clocks'],'scope')
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,items=out,
        link=sha(proof),first=sha(FIRST/'任务.json'),validator=sha(SCRIPT.with_name('fiscal_header_check.py')))

def full_check(path,job,period):
    h=path.with_suffix('.txt.json')
    meta=read(h)
    text=path.read_bytes()
    check(meta['sha256']==sha(path) and meta['bytes']==len(text) and
        meta['url']=='https://www.sec.gov/Archives/edgar/data/'+str(path.relative_to(RAW)),'full source')
    header=text.partition(b'</SEC-HEADER>')[0]
    check(len(header)<len(text) and b'<SEC-HEADER>' in header,'format')
    def lines(label):
        return [v.split(b':',1)[1].strip().decode('ascii') for v in header.splitlines()
               if v.strip().startswith(label+b':')]
    check(lines(b'ACCESSION NUMBER')==[job['acc']] and job['cik'] in lines(b'CENTRAL INDEX KEY')
        and lines(b'CONFORMED PERIOD OF REPORT')==[period.replace('-','')] and
        all(lines(b'FILED AS OF DATE')==[job['filed_'+side].replace('-','')] and
            lines(b'CONFORMED SUBMISSION TYPE')==[job['form_'+side]] for side in ('old','new')),'header identity')
    ticks=re.findall(br'(?m)^<ACCEPTANCE-DATETIME>([^\r\n]+)',header)
    check(ticks==[s.split(b'>',1)[1] for s in header.splitlines() if s.startswith(b'<ACCEPTANCE-DATETIME>')],'clock readback')
    stamp=None
    if not ticks:
        state='NO_CLOCK'
    elif len(ticks)!=1 or not re.fullmatch(b'[0-9]{14}',ticks[0]):
        state='FORMAT_REVIEW'
    else:
        stamp=ticks[0].decode()
        wall=datetime.strptime(stamp,'%Y%m%d%H%M%S')
        choices=[k for k in ('old','new') if datetime.fromisoformat(job[k]).astimezone(NY).replace(tzinfo=None)==wall]
        state=choices[0].upper()+'_NY' if len(choices)==1 else 'TIME_REVIEW'
        if wall.replace(tzinfo=NY,fold=0).utcoffset()!=wall.replace(tzinfo=NY,fold=1).utcoffset():
            state='DST_REVIEW'
    return dict(kind='full',path=str(path),file=meta['sha256'],meta=sha(h),clock=stamp,status=state)

def run(limit):
    guard(OUT,4<<30)
    folder=OUT/'逐件'
    folder.mkdir(parents=True,exist_ok=True)
    cfg=scope()
    rule=save_new(OUT/'范围.json',cfg)
    records={}
    waiting=[]
    stats=Counter()
    groups=defaultdict(Counter)
    attempts=errors=0
    failed=defaultdict(list)
    for prefix in (FIRST,OUT):
        for path in prefix.glob('*-failed-*.json'):
            doc=read(path)
            j=doc['task']
            if doc['status'] in (502,503,504,404) and not doc['retry']:
                failed[j['cik']+'-'+j['acc']].append(doc['status'])
    for key,entry in cfg['items'].items():
        j=entry['job']
        path,meta,_=location(j)
        full=path.parent/(j['acc']+'.txt')
        prev=FIRST/'逐件'/(key+'.json')
        receipt=folder/(key+'.json')
        recovered=receipt.exists() and read(receipt)['evidence']['kind']=='full'
        if not path.exists() and not full.exists() and attempts<limit:
            approved=failed[key].count(404)>0 or len(failed[key])>=2
            if not entry['first'] or approved:
                attempts+=1
                try:
                    check(not meta.exists(),'header metadata without content')
                    time.sleep(.65)
                    if approved:
                        check(not full.with_suffix('.txt.json').exists() and not full.with_suffix('.part').exists(),'incomplete direct document')
                        original(str(full.relative_to(RAW)))
                    else:
                        fetch(j)
                except (URLError,TimeoutError,ConnectionError,ValueError) as err:
                    code=getattr(err,'code',None)
                    retry=err.headers.get('Retry-After') if isinstance(err,HTTPError) else None
                    save_new(OUT/(key+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),rule=rule,task=j,status=code,
                        error=type(err).__name__,retry=retry))
                    errors+=1
                    if code in (401,403,429) or retry or errors>=3 or isinstance(err,ValueError):
                        raise
        if full.exists() and (recovered or not path.exists()):
            proof=full_check(full,j,entry['period'])
        elif path.exists() and (not entry['first'] or prev.exists()):
            raw=validate(j)
            verdict,fields=judge(j,path.read_bytes())
            check(verdict==raw['status'] and fields[b'PERIOD']==raw['periods'],'second reading')
            if entry['first']:
                check(read(prev)==dict(task=j,manifest=cfg['first'],**raw),'primary proof')
            state=verdict if raw['periods']==[entry['period'].replace('-','')] else 'PERIOD_REVIEW'
            proof=dict(kind='header',path=str(path),file=raw['file'],meta=raw['metadata'],
                clock=raw['acceptance'],status=state)
        else:
            check(not receipt.exists(),'referenced original missing')
            waiting.append(key)
            continue
        records[key]=save_new(receipt,dict(rule=rule,key=key,evidence=proof,vendor_at=None,eligible=False))
        stats[proof['status']]+=1
        for bucket in ('regular' if entry['first'] else 'extended',proof['kind'],
             'research' if '2015-01-01'<=j['filed_old']<='2025-12-31' else 'other'):
            groups[bucket][proof['status']]+=1
    check(sha(SCRIPT)==cfg['program'] and len(records)+len(waiting)==len(cfg['items']),'binding')
    payload=dict(binding=rule,records=records,waiting=waiting,counts=dict(stats),scope=len(cfg['items']),
               groups={k:dict(c) for k,c in groups.items()},eligible=False)
    tag=hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('定期核对-'+tag+'.json'),payload),dict(stats),payload['groups'],len(waiting),attempts)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史定期报表.lock'),external_output_lock(M/'早期申报原件.lock'):
        run(p.parse_args().fetch_limit)
