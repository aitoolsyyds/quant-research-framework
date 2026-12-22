"""Retrieve public headers of prior accession candidates. Preserve explicit HTTP gaps."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import argparse
import hashlib
import json
import re
import time
from urllib.error import URLError
from zoneinfo import ZoneInfo

from center import M,V,guard,external_output_lock,read,check,now,sha
from evidence import save_new
from governance import WORK,PLAN,RULE
from daily_index_match import OUT as BASE,POLICY as PRIOR
from fiscal_headers import location,fetch

SCRIPT=Path(__file__)
OUT=WORK/'旧申报头定位'/sha(SCRIPT)[:16]
NY=ZoneInfo('America/New_York')
POLICY=dict(PRIOR,目标='按历史目录、季包与两版申报线索逐件核对早期申报号。',
    范围='全部异号同日表单和先前季包精确期间候选。共同申报保留主体顺序。',
    输入='核对后的登记日原行及历史申报线索，公开 SGML 申报头。',
    输出='每份早期申报的登记、接收、报告期、CIK、申报号、时区和缺口。未公开与未取得分开记录。',
    判断规则='仅对表单、主体、期间、登记日及接收时间吻合的项记一致。404 仅证明本次原件未取得，不能推断删除原因。',
    失败恢复='默认不联网，404 和 410 保留 HTTP 证据，本版本不反复取件。其他异常等待核查，限流、拒绝和等待响应立即停止。',
    独立验收='逐件重验 SHA、元数据、主申报区块及原日期，复核历史索引与财务季度原表。',
    完成条件='全部候选均有证据状态。没有原件时保留缺口。原件一致不能直接用于正式历史研究。')

def config():
    f=BASE/'登记日定位.json'
    r=read(f)
    check(r['plan']==sha(PLAN) and r['program']==sha(SCRIPT.with_name('daily_index_match.py')) and
          all(sha(Path(k))==h for k,h in r['references'].items()),'registry')
    jobs=[]
    for acc,c in sorted(r['records'].items(),key=lambda x:(-x[1]['study'],-x[1]['rows'],x[0])):
        for item in sorted(set(c['ids']+c['other_sources'])):
            jobs.append(dict(cik=c['cik'],acc=item,original=acc,day=c['day'],form=c['form'],end=c['period'],
                  study=c['study'],rows=c['rows'],daily=item in c['ids'],archive=item in c['other_sources']))
    check(len({(r['cik'],r['acc']) for r in jobs})==len(jobs),'nonunique job')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
          source=sha(f),loader=sha(SCRIPT.with_name('fiscal_headers.py')),jobs=jobs)

def review(j):
    p,ref,url=location(j)
    m=read(ref)
    check(m['url']==url and m['status']==200 and sha(p)==m['sha256'] and p.stat().st_size==m['bytes'],'receipt')
    data=p.read_bytes().decode('latin1')
    def fields(k):
        return [s.strip() for s in re.findall(r'(?m)^<'+k+r'>([^\r\n]+)',data)]
    issuers=[c for block in re.findall(r'<FILER>(.*?)</FILER>',data,re.S) for c in re.findall(r'<CIK>(\d+)',block)]
    day=fields('FILING-DATE')
    timecodes=fields('ACCEPTANCE-DATETIME')
    period=fields('PERIOD')
    form=fields('TYPE')
    accession=fields('ACCESSION-NUMBER')
    when=None
    if len(timecodes)==1:
        when=datetime.strptime(timecodes[0],'%Y%m%d%H%M%S').replace(tzinfo=NY)
    if accession!=[j['acc']] or j['cik'] not in issuers or form!=[j['form']] or period!=[j['end'].replace('-','')]:
        state='IDENTITY_OR_PERIOD'
    elif not when or len(day)!=1:
        state='TIME_UNKNOWN'
    elif when.date().isoformat()>j['day'] or day[0]>j['day'].replace('-',''):
        state='LATE'
    else:
        state='EARLY_HEADER'
    return dict(state=state,ciks=issuers,period=period,form=form,acc=accession,day=day,clock=timecodes,
                local=when.isoformat() if when else None,file=str(p),raw=sha(p),metadata=sha(ref),eligible=False)

def run(limit):
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=config()
    rule=save_new(OUT/'范围.json',cfg)
    tried=errors=0
    records={}
    states=Counter()
    pending=[]
    for j in cfg['jobs']:
        key=j['cik']+'-'+j['acc']
        src,ref,url=location(j)
        gap=OUT/(key+'-未取得.json')
        if gap.exists():
            g=read(gap)
            check(g['code'] in (404,410) and g['url']==url and g['rule']==rule,'gap')
        if not src.exists() and not gap.exists():
            check(not ref.exists(),'orphaned metadata')
            if tried>=limit:
                pending.append(key)
                continue
            tried+=1
            try:
                time.sleep(.85)
                fetch(j)
            except (URLError,TimeoutError,ConnectionError) as e:
                status=getattr(e,'code',None)
                retry=getattr(e,'headers',{}).get('Retry-After')
                hit=dict(code=status,retry=retry,url=url,at=now(),rule=rule,error=type(e).__name__)
                if status in (404,410) and not retry:
                    save_new(gap,hit)
                else:
                    save_new(OUT/(key+'-失败-'+str(time.time_ns())+'.json'),hit)
                    pending.append(key)
                    errors+=1
                    if status in (401,403,429) or retry or errors>=3:
                        raise
                    continue
        result=review(j) if src.exists() else dict(state='HTTP_'+str(read(gap)['code']),evidence=sha(gap),eligible=False)
        records[key]=result
        states[result['state']]+=1
    check(sha(SCRIPT)==cfg['program'] and len(records)+len(pending)==len(cfg['jobs']),'coverage')
    suffix=hashlib.sha256(json.dumps(records,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('历史定位-'+suffix+'.json'),dict(binding=rule,records=records,states=dict(states),
        pending=pending,eligible=False)),dict(states),len(pending),tried,errors)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'SEC财报头.lock'),external_output_lock(M/'历史定期报表.lock'):
        run(p.parse_args().fetch_limit)
