"""Reconcile newly indexed 13F documents in place, with no replacement of original evidence."""
import argparse
from collections import Counter
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from center import M,V,guard,sha,read,check,external_output_lock
from governance import WORK,PLAN,RULE
from form13_rollcheck import OUT as REVIEW,SCAN,SOURCE,binding
from form13_direct import RAW,DAY,inspect,raw_path
from form13_original import parse
from filing_history import fetch
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'季度增量申报'/sha(SCRIPT)[:16]/SCAN.name
SOURCE2=REVIEW/'索引复核.json'
def scope():
    binding()
    doc=read(SOURCE2)
    check(sha(SOURCE2)=='96dac0c74fbfe0996c69ee4b39e38d3b6a32ea5e7f6c4b9980cb4212ace22992'
          and doc['source']==sha(SOURCE) and doc['plan']==sha(PLAN) and doc['version']==RULE
          and doc['snapshot']==V and not doc['eligible'],'索引复核')
    change=read(SCAN/'异动.json')
    current={(j['cik'],j['accession']):j for j in read(SCAN/'本期.json')}
    extra=[current[tuple(k)] for k in change['added']]
    check(len(extra)==39 and len(set(r['accession'] for r in extra))==39 and all(
      2000<r['bytes']<30000000 and r['day']==DAY for r in extra),'new forms')
    return extra
def receipt(r):
    return OUT/'逐件'/(r['cik']+'-'+r['accession']+'.json')
def run(limit):
    guard(OUT,2<<30)
    tasks=scope()
    check(0<=limit<=len(tasks),'limit')
    (OUT/'逐件').mkdir(parents=True,exist_ok=True)
    manifest=save_new(OUT/'范围.json',dict(snapshot=V,version=RULE,plan=sha(PLAN),source=sha(SOURCE2),
       script=sha(SCRIPT),tasks=tasks,period=DAY,eligible=False,
       scope='仅新增 HR/HR-A，按原件接收时间核索引，差异保留等待复核；不得替换原始数据。'))
    refs={}
    stats=Counter()
    issued=0
    for r in tasks:
        p=raw_path(r)
        guard(p)
        if not p.is_file():
            check(not receipt(r).exists() and not p.with_suffix('.txt.json').exists(),'missing prior raw')
            if issued>=limit:continue
            issued+=1
            fetch(str(p.relative_to(RAW)))
        check(p.stat().st_size==r['bytes'],'size vs SEC index')
        facts,_=parse(p.read_bytes())
        sec_date=datetime.strptime(facts['accepted_raw'],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York'))
        offset=int((sec_date-datetime.fromisoformat(r['stamp'])).total_seconds())
        # Preserve the vendor index and the header separately. Always compare identifiers, filing day and report period.
        probe=dict(r,stamp=sec_date.isoformat()) if offset else r
        info=inspect(probe,p)
        res=dict(job=r,result=info,manifest=manifest,time_difference_seconds=offset,eligible=False)
        refs[receipt(r).name]=save_new(receipt(r),res)
        stats[info['status']]+=1
        if offset:stats['TIME_REVIEW']+=1
        if len(refs)%10==0:print('verified',len(refs),flush=True)
    print('new',issued,'verified',len(refs),dict(stats),flush=True)
    if len(tasks)==len(refs):
        print(save_new(OUT/'原件.json',dict(manifest=manifest,refs=refs,counts=dict(stats),eligible=False)))
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    args=parser.parse_args()
    with external_output_lock(M/'机构持仓取证.lock'):run(args.fetch_limit)
