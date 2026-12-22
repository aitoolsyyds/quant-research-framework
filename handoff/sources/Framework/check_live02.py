from unittest.mock import patch
from pathlib import Path
import json, portal as p, receipt as r, journal
def inspect():
    with r.shared():
        return r.read(review=r.verified)
base=inspect()
assert base['state']=='diagnostic' and len(base['lines'])==2 and base['current'] is False
real=r.raw_file
for file,expect in [('long.json',{'short'}),('short.json',{'long'}),('scope.json',set()),('manifest.json',set()),('current.json',set())]:
    def mutate(root,path,*args):
        data=real(root,path,*args)
        return data+b' ' if path.endswith('/'+file) else data
    with patch.object(r,'raw_file',mutate):
        bad=inspect()
        assert set(bad['lines'])==expect and bad['current'] is False,(file,bad)
def revoke(root,path,*args):
    if path=='Data/current.json':return b'{"withdrawn_at":"2026-12-22T00:00:00Z"}'
    return real(root,path,*args)
with patch.object(r,'raw_file',revoke):
    assert inspect()['state']=='withdrawn'
assert inspect()==base
a=p.reader.refresh()
b=p.reader.refresh()
assert a['task']==b['task'] and a['incoming']==b['incoming']==base
assert a['current']==b['current']=='unavailable' and not a['candidates'] and not b['candidates']
events=[x for x in journal.history() if x['checked'] in (a['checked'],b['checked'])]
assert len(events)==2 and all(x['incoming']==base for x in events)
assert all('lines' not in e.get('incoming',{}) for e in p.public_history())
out=dict(batch_id=base['batch_id'],sha256=base['sha256'],scope=base['allowed_uses'],
         task=a['task'],refresh=[a['checked'],b['checked']],review=base['review_sha256'],
         clocks_and_counts={k:{i:v[i] for i in ('clock','counts')} for k,v in base['lines'].items()},
         program=a['code'],current=False,eligible_for_rank=False)
target=Path('02-receipt-'+a['task'][:16]+'.json')
if not target.exists():
    with target.open('x') as f:json.dump(out,f,ensure_ascii=False,indent=2)
stored=json.loads(target.read_bytes())
assert stored['task']==a['task'] and stored['sha256']==base['sha256']
print('receipt',target,r.sha(target.read_bytes()),a['checked'],b['checked'])
print('selective loss, shared loss, pointer tampering, revocation, recovery, dedup and history redaction passed')
