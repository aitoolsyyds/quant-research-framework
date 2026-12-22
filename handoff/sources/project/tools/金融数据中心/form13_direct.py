"""Use dated EDGAR filings to investigate the quarter with no SEC bulk release."""
import argparse
from collections import Counter
from datetime import datetime
from pathlib import Path
import hashlib
import json
import re
import time
import urllib.error
from zoneinfo import ZoneInfo

from center import M,V,check,guard,sha,read,now,external_output_lock
from evidence import save_new
from filing_history import fetch
from form13_original import RAW,parse
from form13_availability import filings,OUT as TIMING
from form13_discrepancies import OUT as PRIOR
from form13_match import OUT as MATCH
from governance import WORK,RULE,PLAN
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓逐件补查'/sha(SCRIPT)[:16]
DAY='2026-09-30'
GUIDE=dict(
    subject='仅对无季度批量包的 2026-09-30 申报调查。SEC 索引仅含已记录时段和管理人，未建立应报总体。',
    selection='仅对 SEC 目录有正式申报号的 HR 和 HR/A 原件回查。先检验上一期已核原件的同一批管理人，其他按申报号。通知另列。',
    custody='同一原件只保存一次，保留完整披露和接收时刻。对照本地 SEC 索引与独立解析结果，记录下载差异。',
    check='申报号、CIK、日期、类型、纽约本地接收秒与 UTC 逐项精确比较。附件数量与金额两种实现独立复核。',
    exception='不符、格式变化、超出单件读取限制或文件未取得的原件保留待查。修订与首次披露不合并。',
    limits='回读范围只覆盖申报原件。历史资格、供应商明细、证券身份、报告版本和真实可用时间另行核对。')

def scope(db):
    schedule=read(MATCH/'规则与范围.json')['schedule'][DAY]
    check(schedule['package'] is None,'a bulk release now exists')
    sec=filings(db)
    rule=read(TIMING/'规则与范围.json')
    check(rule['scope']==sec and rule['plan']==sha(PLAN),'filing time source')
    seeds=rule['originals']['tested']
    people={x[0] for x in db.execute('select distinct cik from sec where accessionNumber in ('+
            ','.join('?' for a in seeds)+')',list(seeds)).fetchall()}
    records=db.execute("""select cik,accessionNumber,form,filingDate,acceptanceDateTime,origin,identities
             from sec where reportDate=? order by accessionNumber,cik""",[DAY]).fetchall()
    notices=sum('13F-NT' in r[2] for r in records)
    hr=[dict(cik=c,accession=a,form=f,filed=d,stamp=ts,source=kind,owners=n,pilot=c in people)
        for c,a,f,d,ts,kind,n in records if f in ('13F-HR','13F-HR/A')]
    check(len(hr)+notices==len(records),'form partition')
    return sorted(hr,key=lambda x:(not x['pilot'],x['accession'],x['cik'])),notices,schedule['rows']

def raw_path(row):
    acc=row['accession']
    check(re.fullmatch(r'\d{10}-\d{2}-\d{6}',acc) and re.fullmatch(r'\d{10}',row['cik']),'accession URL')
    return RAW/str(int(row['cik']))/acc.replace('-','')/(acc+'.txt')

def inspect(row,path):
    meta=read(path.with_suffix('.txt.json'))
    check(sha(path)==meta['sha256'] and meta['bytes']==path.stat().st_size and
        meta['url']=='https://www.sec.gov/Archives/edgar/data/'+str(path.relative_to(RAW)),'archive')
    raw=path.read_bytes()
    facts,items=parse(raw)
    local=datetime.fromisoformat(row['stamp']).astimezone(ZoneInfo('America/New_York'))
    comparison=dict(accession=row['accession'],cik=row['cik'],form=row['form'],
        filed=row['filed'].replace('-',''),period=DAY.replace('-',''),accepted_raw=local.strftime('%Y%m%d%H%M%S'))
    check(all(facts[k]==v for k,v in comparison.items()),'EDGAR index vs filing')
    # Independently count numeric fields within the untransformed information-table attachment.
    literal=re.findall(br'<XML>(.*?)</XML>',raw,re.S)[1]
    for name,column in [(b'value','actual_value'),(b'sshPrnamt','actual_qty')]:
        pattern=br'<(?:[\w.-]+:)?'+name+br'>\s*(\d+)\s*</(?:[\w.-]+:)?'+name+br'>'
        nums=re.findall(pattern,literal)
        check(len(nums)==facts['actual_rows'] and sum(map(int,nums))==facts[column],'numeric field replay')
    status='SUM_MATCH'
    if facts['stated_rows']!=facts['actual_rows']:
        status='COUNT_CONFLICT'
    elif facts['stated_value']!=facts['actual_value']:
        status='VALUE_CONFLICT'
    return dict(raw=meta['sha256'],metadata=sha(path.with_suffix('.txt.json')),facts=facts,status=status,
           distinct_keys=len(items),relative_path=str(path.relative_to(RAW)),delta=facts['actual_value']-facts['stated_value'])

def run(limit):
    guard(OUT,4<<30)
    check(limit>=0,'negative request count')
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        tasks,notices,rows=scope(db)
    program=sha(SCRIPT)
    manifest=save_new(OUT/'申报目标.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,program=program,
       policy=GUIDE,timing=sha(TIMING/'规则与范围.json'),prior=sha(PRIOR/'差异原件.json'),
       quarter=DAY,positions=rows,notices=notices,tasks=tasks))
    jobs=OUT/'逐件'
    jobs.mkdir(exist_ok=True)
    refs={}
    counts=Counter()
    tried=0
    failures=0
    check(len({(j['cik'],j['accession']) for j in tasks})==len(tasks),'duplicate task')
    for row in tasks:
        key=row['cik']+'-'+row['accession']
        target=jobs/(key+'.json')
        source=raw_path(row)
        if target.exists():
            info=read(target)
            check(info['manifest']==manifest and info['job']==row and info['result']['raw']==sha(source)
                  and info['result']['metadata']==sha(source.with_suffix('.txt.json')),'direct reference')
        else:
            if not source.exists() and (tried>=limit or row['owners']!=1):
                continue
            try:
                if not source.exists():
                    check(not source.with_suffix('.txt.json').exists(),'unrecovered original')
                    time.sleep(.75)
                    guard(source,3<<30)
                    tried+=1
                    fetch(str(source.relative_to(RAW)))
                result=inspect(row,source)
                check(sha(SCRIPT)==program,'program drift')
                info=dict(manifest=manifest,job=row,result=result)
                save_new(target,info)
            except (urllib.error.URLError,TimeoutError,ConnectionError,ValueError,SyntaxError,UnicodeError) as err:
                code=getattr(err,'code',None)
                retry=err.headers.get('Retry-After') if code else None
                failures+=1
                save_new(OUT/(key+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),task=key,manifest=manifest,
                    error=type(err).__name__,http=code,retry_after=retry,detail=str(err)[:180] if isinstance(err,ValueError) else ''))
                print(key,code,type(err).__name__,flush=True)
                if code in (401,403,429) or retry or failures>=3:
                    raise RuntimeError('inspect SEC exceptions before continuing') from err
                continue
        counts[info['result']['status']]+=1
        counts['lines']+=info['result']['facts']['actual_rows']
        counts['pilot']+=int(row['pilot'])
        refs[key]=sha(target)
    key=hashlib.sha256(json.dumps(refs,sort_keys=True).encode()).hexdigest()[:16]
    path=OUT/('逐件回读-'+key+'.json')
    digest=save_new(path,dict(manifest=manifest,receipts=refs,counts=dict(counts),expected=len(tasks),
             unverified=len(tasks)-len(refs),notices=notices,usage_approved=False))
    print(path,digest,len(refs),len(tasks),notices,dict(counts),tried,failures,flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'机构持仓取证.lock'):
        run(parser.parse_args().fetch_limit)
