"""Retain reverse-date 13F filings for document reconciliation only. Never infer public availability."""
import argparse
from collections import defaultdict
from pathlib import Path

from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import PLAN,RULE
from form13_direct import raw_path,inspect,OUT as DIRECT
from form13_chronology import OUT as CLOCK,offset,document
from form13_positions import source,verify_file

SCRIPT=Path(__file__)

def review(apply=False):
    guard(DIRECT)
    origin=DIRECT/'申报目标.json'
    original=read(origin)
    manifest=sha(origin)
    rule=CLOCK/'规则.json'
    binding=read(rule)
    check(original['program']==sha(SCRIPT.with_name('form13_direct.py')) and
          binding['program']==sha(SCRIPT.with_name('form13_chronology.py')) and
          binding['positions']==sha(SCRIPT.with_name('form13_positions.py')) and
          original['plan']==binding['plan']==sha(PLAN) and original['snapshot']==V and original['version']==RULE
          and binding['jobs']==manifest,'chronology inputs')
    failed=defaultdict(dict)
    for f in sorted(DIRECT.glob('*-failed-*.json')):
        issue=read(f)
        if issue.get('error')=='ValueError' and issue.get('detail')=='SEC acceptance' and \
          issue.get('http') is None and issue.get('retry_after') is None and issue.get('manifest')==manifest:
            key=issue['task']
            check(f.name.startswith(key+'-failed-'),'failure link')
            failed[key][f.name]=sha(f)
    valid={}
    for row in original['tasks']:
        key=row['cik']+'-'+row['accession']
        if key not in failed:
            continue
        path=raw_path(row)
        check(offset(row['stamp'],row['filed'])>0 and row['owners']==1,'unrelated exception')
        try:
            inspect(row,path)
        except ValueError as err:
            check(str(err)=='SEC acceptance','different validation failure')
        else:
            raise ValueError('exception not reproduced')
        evidence=CLOCK/(key+'.json')
        record=document(row)
        check(read(evidence)==dict(rule=sha(rule),job=row,record=record) and record['delta_days']>0 and
              record['result']['status']=='DATE_REVIEW' and record['eligible'] is False and
              record['vendor_available_at'] is None,'unverified date exception')
        payload=dict(manifest=manifest,job=row,result=record['result'],rule=sha(rule),chronology=sha(evidence),
          original_failures=failed[key],program=sha(SCRIPT),usage_approved=False,eligible=False,
          condition='原件两路复核一致。登记与接收日期先后异常，保留隔离，不得直接估计可用时点。')
        valid[key]=(row,payload)
    check(set(valid)==set(failed),'exception scope')
    for row,payload in valid.values():
        path=source(row)
        if apply:
            save_new(path,payload)
        if path.exists():
            check(read(path)==payload and verify_file(row,manifest)==payload['result'],'exception receipt mismatch')
    print('dated exceptions',len(valid),'applied' if apply else 'read only','eligible',0)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--apply',action='store_true')
    if p.parse_args().apply:
        with external_output_lock(M/'机构持仓取证.lock'):
            review(True)
    else:
        review()
