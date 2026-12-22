from copy import deepcopy
from unittest.mock import patch
from pathlib import Path
import portal, receipt as r, freshness as f, json, journal, versions,coverage02
reader=portal.reader
a=reader.refresh()
status=a['freshness']
assert status['state']=='historical_receipt' and status['sources']==48 and status['total']==5585
assert len(status['missing'])==4 and not a['candidates'] and a['hold']=='pending'
with r.shared():
    p=r.parse(r.raw_file(r.ROOT,f.PATH))
    m=r.parse(r.raw_file(r.ROOT,'Data/current_check/'+p['manifest']))
    refs={k:coverage02.source(k,v,reader.source_cache) for k,v in m['sources'].items()}
    for n in range(7):
        s=deepcopy(m['summary'])
        if n==0:
            counts=s['classification']['exclusive_counts']
            counts['test_issue']+=1
            counts['name_only_status_N']-=1
        if n==1:s['price_receipt']['unseen_sessions_since_archive'][0]='2026-12-20'
        if n==2:s['price_receipt']['last_archived_expiry']=s['captured']
        if n==3:s['lines']['long']['candidate_count']=0
        if n==4:s['lines']['short']['current']=True
        if n==5:s['directory_transition']['digest']='0'*64
        if n==6:s['directory']['proves_ordinary_stock_eligibility']=True
        try:f.reconcile(s,refs,m)
        except ValueError:pass
        else:raise AssertionError(n)
actual=r.raw_file
def changed(root,path,*args):
    raw=actual(root,path,*args)
    return raw+b' ' if path==f.PATH else raw
with patch.object(r,'raw_file',changed):
    x=reader.refresh()
    assert x['freshness']==dict(state='unreviewed') and x['personal']['state']=='reconciled' and not x['candidates']
b=reader.refresh()
assert b['freshness']==status and a['task']==b['task'] and a['version_key']==b['version_key']
assert all('freshness' not in v for v in portal.public_history())
events=[e for e in journal.history() if e['checked'] in [a['checked'],b['checked']]]
assert len(events)==2 and all(e['freshness']==status and versions.verify(e,versions.area())=='verified' for e in events)
proof=dict(**status,task=a['task'],program=a['code'],version=a['version_key'],refresh=[x['checked'] for x in events],
           historical_picks=False,automated_schedule=False,outcomes_read=False,post2020_price_rows_read=False)
dest=Path('02-current_check-receipt-'+a['task'][:16]+'.json')
if not dest.exists():
    with dest.open('x') as stream:json.dump(proof,stream,indent=2)
assert r.parse(dest.read_bytes())['lines']==status['lines']
print(dest,r.sha(dest.read_bytes()),proof['refresh'])
print('48 hashes, 5585 directory rows, 11 receipts, 4 missing sessions, 7 mutations, pointer drift and restoration passed')
