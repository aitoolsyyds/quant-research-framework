"""Register only the partial diagnostic from the three independent D006 checks."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sqlite3
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE,DB
from evidence import save_new,commit
from daily_rebuild import OUT as MAIN, FIELDS, STATUS
from daily_intervals import OUT as ALT, sources
from daily_trace import OUT as CHECK

SCRIPT=Path(__file__)
OUT=WORK/'每日基本面分区证据'/sha(SCRIPT)[:16]
TARGET=OUT/'每日基本面.json'

def run(register):
    guard(OUT)
    cfg=sources()
    primary=read(MAIN/'范围.json')
    summary=Path(cfg['first'])
    first=read(summary)
    rule=ALT/'规则.json'
    alt=ALT/'全期复核.json'
    second=read(alt)
    third=CHECK/'原文复算.json'
    raw=read(third)
    check(read(rule)==cfg and second['binding']==sha(rule) and second['complete_scope'] and
      raw['binding']==sha(CHECK/'范围.json') and read(CHECK/'范围.json')['prior']==sha(alt) and
      read(CHECK/'范围.json')['program']==sha(SCRIPT.with_name('daily_trace.py')),'review scope')
    check(set(first['parts'])==set(second['parts'])==set(raw['parts']) and
       all(len(x['policy'])==16 for x in [cfg,primary,read(CHECK/'范围.json')]),'partitions and rules')
    refs=[MAIN/'范围.json',summary,rule,alt,CHECK/'范围.json',third,Path(cfg['offline'])]
    states={}
    totals=Counter()
    evidence=Counter()
    counts={k:Counter() for k in FIELDS}
    transitions=Counter()
    residual=Counter()
    for y,h in first['parts'].items():
        one=MAIN/y/'回读.json'
        two=ALT/y/'原式复核.json'
        three=CHECK/y/'回读.json'
        a,b,c=map(read,[one,two,three])
        check(sha(one)==h==b['prior'] and sha(two)==second['parts'][y]==c['prior'] and sha(three)==raw['parts'][y]
           and a['binding']==cfg['formula'] and b['rule']==second['binding'] and c['binding']==raw['binding'],'annual receipts')
        check(sha(one.parent/'每日核对.parquet')==a['sha256'] and sha(two.parent/'企业价值顺序.parquet')==b['file'] and
              sha(three.parent/'复查.parquet')==c['sha256'] and b['difference']==c['differences']==0,'audit files')
        check(not any(t['eligible'] for t in (a,b,c)) and a['stats']['rows']==b['rows']==sum(r[-1] for r in b['groups'])
          and c['samples']==sum(r[-1] for r in c['regions']) and c['scope']==sum(r[-1] for r in c['stats']),'coverage')
        check(a['id']==primary['jobs'][a['daily']]['id'] and a['id'] not in states,'task')
        states[a['id']]='PARTIAL'
        refs.extend([one,two,three])
        totals.update(a['stats'])
        evidence.update(samples=c['samples'],outliers=c['scope'])
        for k in FIELDS:
            check(sum(a['groups'][k].values())==b['rows'],'annual counts')
            counts[k].update(a['groups'][k])
        for m,e,z,s,n in b['groups']:
            transitions[(m,e,z,s)]+=n
        for e,why,n in c['stats']:
            residual[e,why]+=n
    check(totals==first['stats'] and totals['rows']==primary['expected']==second['rows']==sum(transitions.values()) and
          totals['rows']*len(FIELDS)==second['fields'] and counts==first['groups'],'all rows and fields')
    check(evidence==raw['counts'] and evidence['outliers']==sum(residual.values()) and
       sorted([*k,n] for k,n in transitions.items())==second['groups'] and sorted([*k,n] for k,n in residual.items())==raw['groups'],'tests')
    check(set(states)=={x['id'] for x in primary['jobs'].values()},'registry mapping')
    stats=Counter()
    for (m,e,z,s),n in transitions.items():
        if e==3:
            stats[['became_inside','became_tie','still_outside','marketcap_tie','no_input'][z]]+=n
        if e in (0,1) and z==2:
            stats['new_outside']+=n
    check(sum(v for k,v in stats.items() if k!='new_outside')==counts['ev']['OUTSIDE'],'EV scope')
    receipt=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),states=states,stats=dict(totals),
         fields=second['fields'],groups=first['groups'],ev_order=dict(stats),residual=raw['groups'],independent=raw['counts'],
         evidence={str(p):sha(p) for p in refs},applied=0,eligible=False,
         limits=['仅同源内部推算和独立程序复核。正式使用仍需证券身份、原始财报与价格、公告可用时点和精度证据。',
                 '保留全精度基线及先取整实验，不用单行结果择优。新顺序更接近多数企业价值，但另有新增差异，不能视为已证实供应商公式。'])
    if register:
        OUT.mkdir(parents=True,exist_ok=True)
        save_new(TARGET,receipt)
        commit({k:(v,TARGET) for k,v in states.items()})
    check(read(TARGET)==receipt,'readback')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        selected={k:json.loads(e) for k,s,e in db.execute('select id,state,evidence from work_units where version=?',(RULE,))
                  if k in states and s=='PARTIAL'}
        check(selected=={k:dict(path=str(TARGET),sha256=sha(TARGET)) for k in states},'evidence register')
    print(TARGET,sha(TARGET),len(states),dict(totals),dict(stats))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--register',action='store_true')
    with external_output_lock(M/'每日基本面分区核对.lock'):
        run(parser.parse_args().register)
