"""Trace daily records predating their unique candidate SEC acceptance, retaining original anomalies."""
import argparse
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.error import URLError
from pathlib import Path
import hashlib
import json
import re
import time
from center import M,V,guard,read,sha,check,now,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from daily_exposure import OUT as BASE, POLICY as PRIOR
from fiscal_headers import fetch,location

SCRIPT=Path(__file__)
OUT=WORK/'每日接收时序调查'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='逐件核对申报受理日迟于每日诊断观察日的原因。',
 范围='全部 AFTER_DAY 记录。按主体和申报号去重，检查历史月份交集及同一申报的其他记录。',
 判断规则='逐份核对 SGML 头的登记日、接收秒、报告期、类型、主申报主体。接收晚于观察日只说明此份档案不能提前作证，追查旧版及补录。',
 核验依据='原始头字段、SEC 索引和实际每日关联。原件接收不证明第一次公开，提交主档不自动具有历史资格。',
 输入='全部每日时点关联、头文件与历史差异证据。',
 输出='逐个申报及涉及的实际观察日、原件摘要、两路时点与差异，调查状态和未完项。',
 失败恢复='无参数仅回放。只给未取得的头使用取件预算。遇限流或拒绝停止网络部分，已验收原件保留。',
 独立验收='原件按原始行和标签两路回读，按纽约当地与 UTC 核实，和登记日及候选时间逐一对照。',
 完成条件='所有反向日期均保留键、调查状态和缺口。没有已验旧版之前不用于历史查询。')
NY=ZoneInfo('America/New_York')

def tasks():
    ref=BASE/'时间和依赖证据.json'
    cfg=read(ref)
    lookup=BASE/'报表关联.parquet'
    check(cfg['plan']==sha(PLAN) and cfg['binding']==sha(BASE/'范围.json') and cfg['reports']==sha(lookup),'report')
    parts=[]
    for y,h in cfg['parts'].items():
        p=BASE/y/'回读.json'
        f=p.parent/'暴露.parquet'
        check(sha(p)==h and read(p)['file']==sha(f),'key reference')
        parts.append(str(f))
    with connect() as d:
        d.read_parquet(parts).create_view('daily')
        d.read_parquet(str(lookup)).create_view('r')
        c=d.execute("""select cik,possible_id acc,ticker,form,filed::varchar day_key,period::varchar period_end,
          indexed_utc,accepted_utc,clock_source,list(trade_day::varchar order by trade_day) observations,
          countif(trade_day between '2015-01-01' and '2025-12-31') research
          from daily join r using(ticker,filed,period) where timing='AFTER_DAY' group by all
          order by research desc, count(*) desc, cik, possible_id""")
        cols=[v[0] for v in c.description]
        items=[dict(zip(cols,row)) for row in c.fetchall()]
    check(sum(len(j['observations']) for j in items)==cfg['time']['AFTER_DAY'] and
          len({(j['cik'],j['acc']) for j in items})==len(items),'coverage')
    for j in items:
        limit=datetime.fromisoformat(j['accepted_utc']).astimezone(NY).date().isoformat()
        check(j['day_key']<=min(j['observations'])<=max(j['observations'])<limit,'interval')
    return dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,prior=sha(ref),jobs=items,
             downloader=sha(SCRIPT.with_name('fiscal_headers.py')))

def review(j):
    src,ref,url=location(j)
    doc=read(ref)
    raw=src.read_bytes()
    check(doc['sha256']==sha(src) and doc['url']==url and doc['bytes']==len(raw),'receipt')
    def fields(key):
        rows=[line.split(b'>',1)[1].strip() for line in raw.splitlines() if line.upper().startswith(b'<'+key+b'>')]
        check(rows==[v.strip() for v in re.findall(br'(?im)^<'+key+br'>([^\r\n]*)',raw)],'header lines')
        return [v.decode('ascii') for v in rows]
    acc=fields(b'ACCESSION-NUMBER')
    cik=fields(b'CIK')
    period=fields(b'PERIOD')
    form=fields(b'TYPE')
    day=fields(b'FILING-DATE')
    clocks=fields(b'ACCEPTANCE-DATETIME')
    clock=datetime.fromisoformat(j['accepted_utc']).astimezone(NY).strftime('%Y%m%d%H%M%S')
    if acc!=[j['acc']] or j['cik'] not in cik or period!=[j['period_end'].replace('-','')] or form!=[j['form']]:
        status='IDENTITY_REVIEW'
    elif day!=[j['day_key'].replace('-','')]:
        status='DAY_REVIEW'
    elif not clocks:
        status='NO_CLOCK'
    elif clocks==[clock]:
        status='LATER_ACCEPTANCE'
    else:
        status='TIME_REVIEW'
    return dict(path=str(src),file=doc['sha256'],meta=sha(ref),acc=acc,cik=cik,period=period,form=form,day=day,
           clock=clocks,expected_clock=clock,status=status,eligible=False)

def run(limit):
    guard(OUT,3<<30)
    folder=OUT/'逐份'
    folder.mkdir(exist_ok=True,parents=True)
    cfg=tasks()
    tag=save_new(OUT/'范围.json',cfg)
    attempts=errors=0
    links={}
    pending=[]
    counts,days,cohort=Counter(),Counter(),Counter()
    for j in cfg['jobs']:
        k=j['cik']+'-'+j['acc']
        p=folder/(k+'.json')
        src,ref,_=location(j)
        if not src.exists():
            check(not p.exists() and not ref.exists(),'orphan')
            if attempts>=limit:
                pending.append(k)
                continue
            attempts+=1
            time.sleep(.85)
            try:
                fetch(j)
            except (URLError,TimeoutError,ConnectionError) as err:
                code=getattr(err,'code',None)
                retry=getattr(err,'headers',{}).get('Retry-After')
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(rule=tag,code=code,retry=retry,error=type(err).__name__,at=now()))
                pending.append(k)
                errors+=1
                if code in (401,403,429) or retry or errors>=3:
                    raise
                continue
        check(sha(SCRIPT)==cfg['program'],'configuration')
        item=review(j)
        links[k]=save_new(p,dict(rule=tag,result=item))
        counts[item['status']]+=1
        days[item['status']]+=len(j['observations'])
        cohort[item['status']]+=j['research']
    suffix=hashlib.sha256(json.dumps(links,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('时点回查-'+suffix+'.json'),dict(rule=tag,records=links,waiting=pending,counts=dict(counts),
       observations=dict(days),research=dict(cohort),eligible=False)),dict(counts),dict(days),dict(cohort),len(pending),attempts,errors)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'SEC财报头.lock'),external_output_lock(M/'历史定期报表.lock'):
        run(p.parse_args().fetch_limit)
