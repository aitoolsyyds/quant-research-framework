"""No price, ID or derived ratio in receipts or test output."""
from unittest.mock import patch
import receipt as r, personal as h, portal, journal, versions, json
from pathlib import Path

def semantic():
    import audit_personal as audit
    from copy import deepcopy
    with r.shared():
        envelope=h.envelope({})
        for field in ('permanent_vendor_key_sha256','id_sha256','record_key','sec_reference','cik','issuer'):
            temp=deepcopy(envelope)
            left,right=temp[2]
            left[field],right[field]=right[field],left[field]
            with patch.object(h,'envelope',return_value=temp):
                try:audit.run()
                except ValueError:pass
                else:raise AssertionError(field)
        for field,value in [('basis','close'),('volume_positive',False),('input_sessions',[]),
                ('snapshot_ratio','1.0000000000'),('unit','percent'),('eligible',True),('signal_available_at','unknown'),
                ('sha256_input_rows','0'*64),('sha256_event_rows','0'*64),('updates_after_lock',-1)]:
            temp=deepcopy(envelope)
            temp[2][0]['lines']['long'][field]=value
            with patch.object(h,'envelope',return_value=temp):
                try:audit.run()
                except ValueError:pass
                else:raise AssertionError(field)
        with patch.object(h,'envelope',return_value=envelope):
            proof=audit.run()
            assert proof['points']==46
        print('6 ownership swaps, 10 window changes rejected, original restored')

def live():
    reader=portal.reader
    a=reader.refresh()
    base=a['personal']
    assert base['state']=='reconciled' and not any(base[k] for k in ('current','positions','rank'))
    assert len(a['archive_checks'])==2 and sum(len(x['windows']) for x in a['archive_checks'])==4
    real=r.raw_file
    for suffix in ('personal/current.json','checks.json','entitlement-personal.json',h.PROOF[:12]+'.json'):
        def replace(root,key,*args):
            data=real(root,key,*args)
            return data+b' ' if key.endswith(suffix) else data
        with patch.object(r,'raw_file',replace):
            x=reader.refresh()
            assert not x['archive_checks'] and not x['candidates'] and x['hold']=='pending'
            assert len(x['reports'])==2 and x['incoming']['state']=='diagnostic'
    with patch.object(portal.filing,'read',return_value=({'state':'failed'},[])):
        x=reader.refresh()
        assert not x['archive_checks'] and x['coverage']['state']=='coverage'
    assert not reader.refresh('offline_export')['archive_checks']
    b=reader.refresh()
    assert a['task']==b['task'] and a['archive_checks']==b['archive_checks'] and a['version_key']==b['version_key']
    times=[a['checked'],b['checked']]
    events=[x for x in journal.history() if x['checked'] in times]
    assert len(events)==2
    for x in events:
        assert versions.verify(x,versions.area())=='verified' and x['personal']==base
        assert 'archive_checks' not in x and 'ratio' not in json.dumps(x['personal'])
    assert all('personal' not in x and 'archive_checks' not in x for x in portal.public_history())
    proof=dict(**base,task=a['task'],version=a['version_key'],program=a['code'],refresh=times,
               historical_picks=False,automated_schedule=False,source_review='SEC cover + vendor key + frozen assignment',
               long_points=24,short_points=22,scope_limit='local subscriber, personal archive arithmetic only')
    dest=Path('02-personal-receipt-'+a['task'][:16]+'.json')
    if not dest.exists():
        with dest.open('x') as f:json.dump(proof,f,indent=2)
    assert r.parse(dest.read_bytes())['payload']==base['payload']
    print(dest,r.sha(dest.read_bytes()),times)
    print('two independent refreshes, four tamper cases, SEC withdrawal, offline omission, recovery, history redaction verified')
if __name__=='__main__':
    import sys
    semantic() if 'semantic' in sys.argv else live()
