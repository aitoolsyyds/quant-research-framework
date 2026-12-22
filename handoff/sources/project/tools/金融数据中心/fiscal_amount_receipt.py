"""Bind only new partial evidence to unclaimed financial partitions and preserve prior receipts."""
import argparse
import json
import sqlite3
from pathlib import Path
from collections import Counter

from center import V,M,guard,external_output_lock,sha,check,read
from governance import WORK,PLAN,RULE,DB
from evidence import save_new,commit
from fiscal_amount_check import OUT as CHECK,verified
from fiscal_amounts import OUT as AM
from fiscal_amount_impact import OUT as IMP
from fiscal_scale import OUT as SCALE
from fiscal_orphans import OUT as GAP
from fiscal_numeric_audit import OUT as NA
from fiscal_numeric import OUT as NUM

SCRIPT=Path(__file__)
OUT=WORK/'财务金额分区证据'/sha(SCRIPT)[:16]
def run(register):
    guard(OUT)
    cfg,summary=verified()
    validation=read(CHECK/'逐年复核.json')
    check(sha(CHECK/'范围.json')==validation['binding'] and validation['counts']==summary['counts']
      and set(validation['parts'])==set(summary['parts']) and sha(AM/'逐键汇总.json')==read(CHECK/'范围.json')['scope'],'results')
    refs=[NUM/'范围.json',NUM/'金额原件.json',NA/'范围.json',NA/'独立复核.json',AM/'范围.json',AM/'逐键汇总.json',
          CHECK/'范围.json',CHECK/'逐年复核.json',IMP/'范围.json',IMP/'回查/回读.json',SCALE/'范围.json',SCALE/'单位与原件.json',
          GAP/'范围.json',GAP/'缺口追溯.json']
    for y,h in validation['parts'].items():
        path=CHECK/(y+'.json')
        report=read(path)
        check(sha(path)==h and report['binding']==validation['binding'] and report['difference']==0 and
               report['source']==summary['parts'][y],'year audit')
        groups=Counter()
        for dim,col,state,n in read(AM/y/'回读.json')['summary']:
            groups[state]+=n
        check(groups==Counter(report['counts']),'year ledger')
    impact=read(IMP/'回查/回读.json')
    check(impact['binding']==sha(IMP/'范围.json') and sha(CHECK/'逐年复核.json')==read(IMP/'范围.json')['checks'],'impact')
    for name,h in impact['files'].items():
        f=IMP/'回查'/name
        check(sha(f)==h,'impact outputs')
        refs.append(f)
    old=read(SCALE/'单位与原件.json')
    check(sha(SCALE/'范围.json')==old['rule'] and read(SCALE/'范围.json')['origin']==sha(IMP/'回查/回读.json')
        and sum(old['months'].values())==impact['results']['selected']['thousand'] and
        all(sha(Path(r['source']))==r['sha256'] for r in old['evidence']),'filings')
    gap=read(GAP/'缺口追溯.json')
    check(sha(GAP/'范围.json')==gap['rule'] and read(GAP/'范围.json')['audit']==sha(NA/'独立复核.json') and
          gap['counts']['source_lines']==read(NA/'独立复核.json')['counts']['unlinked'],'quarter gap')
    target=OUT/'资产负债核验.json'
    prior={}
    states={}
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as c:
        for k,state,data in c.execute('select id,state,evidence from work_units where version=?',(RULE,)):
            if k not in cfg['jobs']:
                continue
            if state=='PENDING' or (data and json.loads(data)['path']==str(target)):
                check(state=='PENDING' or (state=='PARTIAL' and target.exists() and json.loads(data)['sha256']==sha(target)),'updated evidence')
                states[k]='PARTIAL'
            else:
                ptr=json.loads(data)
                path=Path(ptr['path'])
                check(sha(path)==ptr['sha256'] and read(path)['states'][k]==state,'existing proof')
                prior[k]=ptr
    check(set(states)|set(prior)==set(cfg['jobs']) and len(cfg['jobs'])==3*len(cfg['files']),'task coverage')
    data=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),states=states,previous=prior,eligible=False,
          evidence={str(f):sha(f) for f in refs},rows=cfg['rows'],field_occurrences=sum(summary['counts'].values()),
          counts=summary['counts'],impact=impact['results'],quarterly=gap['counts'],filing_months=old['months'],
          applied=0,limits=['Q10、Q11、Q21 仅登记资产、负债、归母权益候选复核及旧分母关联，禁止推断分区全部通过。',
               '实际来源或币种不明及早期缺少季度证据时只记缺口，其他字段及更正依赖待核。旧回执与本次补充证据并用。'])
    if register:
        OUT.mkdir(parents=True,exist_ok=True)
        save_new(target,data)
        commit({k:(s,target) for k,s in states.items()})
    check(target.exists() and read(target)==data,'receipt')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as c:
        refs={k:json.loads(e) for k,state,e in c.execute('select id,state,evidence from work_units where version=?',(RULE,))
               if k in states and state=='PARTIAL'}
        check(refs=={k:dict(path=str(target),sha256=sha(target)) for k in states},'registry')
    print(target,sha(target),len(states),len(prior),data['field_occurrences'])

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--register',action='store_true')
    with external_output_lock(M/'资产负债分区核对.lock'):
        run(parser.parse_args().register)
