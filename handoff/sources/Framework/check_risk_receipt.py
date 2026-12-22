import portal, risk_receipt as rr, receipt as r,versions,json,journal
from unittest.mock import patch
from pathlib import Path
reader=portal.reader
a=reader.refresh()
proof=a['risk_review']
assert proof['state']=='arithmetic_only' and proof['sources']==73
assert not any(proof[k] for k in ('current','rank','positions','numeric_display','signal'))
assert all(set(v)=={'available','observed','late','sessions','windows'} and not v['available'] for v in proof['lines'].values())
real=r.raw_file
for kind in ('release','mid_read','proof'):
    count=0
    def change(root,name,*args):
        global count
        data=real(root,name,*args)
        if name==rr.EVIDENCE:
            count+=1
            if kind=='release' or kind=='mid_read' and count==2:return data+b' '
        if kind=='proof' and name.startswith('01-risk-check-'):raise FileNotFoundError()
        return data
    with patch.object(r,'raw_file',change):
        x=reader.refresh()
        assert x['risk_review']=={'state':'unavailable'} and not x['candidates'] and x['hold']=='pending'
        assert x['personal']==a['personal'] and x['task']!=a['task']
assert rr.read({'state':'manual_only'}, {})=={'state':'not_applicable'}
assert not any('risk_review' in e for e in portal.public_history())
b=reader.refresh()
assert a['task']==b['task'] and a['version_key']==b['version_key'] and b['risk_review']==proof
events=[x for x in journal.history() if x['checked'] in (a['checked'],b['checked'])]
assert len(events)==2 and all(versions.verify(x,versions.area())=='verified' for x in events)
out=dict(**proof,refresh=[x['checked'] for x in events],version=a['version_key'],program=a['code'],task=a['task'])
target=Path('01-risk-receipt-'+a['task'][:16]+'.json')
if not target.exists():
    with target.open('x') as f:json.dump(out,f,indent=2)
assert r.parse(target.read_bytes())['evidence']==proof['evidence']
print(target,r.sha(target.read_bytes()),'drift, mid-read change, missing proof, manual use and restoration verified')
