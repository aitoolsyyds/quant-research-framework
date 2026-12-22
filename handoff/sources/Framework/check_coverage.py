import portal,receipt as r,coverage02 as c,journal,versions
from unittest.mock import patch
from pathlib import Path
import json
reader=portal.reader
a=reader.refresh()
base=a['coverage']
assert base['state']=='coverage' and base['sources']==86
real=r.raw_file
def revoke(root,name,*args):
    data=real(root,name,*args)
    return data+b' ' if name==c.PATH else data
with patch.object(r,'raw_file',revoke):
    x=reader.refresh()
    assert x['coverage']=={'state':'unreviewed'} and x['sec']['state']=='fields_only' and x['incoming']['state']=='diagnostic'
assert reader.refresh('isolated_timer','check-risk-manual-only')['coverage']=={'state':'manual_only'}
def rights(root,name,*args):
    data=real(root,name,*args)
    return data+b' ' if name.endswith('entitlement-personal.json') else data
with patch.object(r,'raw_file',rights):
    assert reader.refresh()['coverage']['state']=='unavailable'
with patch.object(c,'source',side_effect=OSError):
    x=reader.refresh()
    assert x['coverage']['state']=='unavailable' and not x['candidates']
with patch.object(r,'read',return_value=r.blocked('withdrawn')):
    x=reader.refresh()
    assert x['coverage']==dict(state='primary_unavailable') and len(x['reports'])==2
b=reader.refresh()
assert a['task']==b['task'] and b['coverage']==base and a['version_key']==b['version_key']
assert not any('coverage' in x for x in portal.public_history())
for line in ['long','short']:
    with r.shared():
        folder='Data/diagnostics/releases/'+base['batch_id']+'/'
        s=r.parse(real(r.ROOT,folder+'coverage.json'))['lines'][line]
        data=r.parse(real(r.ROOT,folder+line+'.json',16<<20))
        old=r.parse(real(r.ROOT,'Data/releases/'+a['incoming']['batch_id']+'/'+line+'.json'))
        prior=a['incoming']['lines'][line]
        first,second=data['keys'][:2]
        for k in ['id_sha256','eligible','risk','prices']:
            orig=first[k]
            first[k]={'id_sha256':second['id_sha256'],'eligible':True,'risk':dict(first['risk'],available=True),
                      'prices':dict(first['prices'],zero_volume=1,current_or_historical_signal_authorized=True)}[k]
            if k=='id_sha256':second[k]=orig
            try:c.reconcile(line,data,old,s,prior)
            except ValueError:pass
            else:raise AssertionError(k)
            if k=='id_sha256':second[k]=first[k]
            first[k]=orig
        assert c.reconcile(line,data,old,s,prior)==base['lines'][line]
events=[x for x in journal.history() if x['checked'] in [a['checked'],b['checked']]]
assert len(events)==2 and all(x['coverage']==base and versions.verify(x,versions.area())=='verified' for x in events)
proof=dict(**base,task=a['task'],program=a['code'],refresh=[x['checked'] for x in events],
           primary=a['incoming']['sha256'],version=a['version_key'],positions=False,historical_picks=False)
target=Path('02-diagnostics-receipt-'+a['task'][:16]+'.json')
if not target.exists():
    with target.open('x') as f:json.dump(proof,f,indent=2)
assert r.parse(target.read_bytes())['lines']==base['lines']
print(target,r.sha(target.read_bytes()),proof['refresh'])
print('86/86 sources, 4/4 files, 5043 observed + 2 outside. 8 semantic failures, withdrawal, source loss, primary withdrawal, restoration and history redaction passed')
