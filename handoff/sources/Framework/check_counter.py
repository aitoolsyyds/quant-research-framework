import receipt as r
from pathlib import Path
import json
from datetime import datetime,timezone
with r.shared():
    raw=r.raw_file(r.ROOT,'Data/readback-01.json')
    j=r.parse(raw)
    path=Path('02-receipt-'+j['task'][:16]+'.json')
    assert r.sha(path.read_bytes())==j['receipt']
    rec=r.parse(path.read_bytes())
    browser=r.parse(Path('02-browser-receipt-'+j['task'][:16]+'.json').read_bytes())
    for k,v in rec.items():assert browser[k]==v
    assert j['checked_lines']==rec['clocks_and_counts'] and j['code_at_refresh']==rec['program']
    assert j['task']==rec['task'] and j['review']==rec['review'] and rec['scope']==j['uses']
    assert not any(j[k] for k in ('formal','rank','current'))
    assert j['batch_id']==rec['batch_id'] and j['manifest_sha256']==rec['sha256']
    assert set(rec['refresh'])==set(j['manual_events'])
    ev=dict(j['manual_events'])
    ev.update({v['checked']:v['sha256'] for v in browser['browser_events']})
    assert len(ev)==4
    for stamp,digest in ev.items():
        entry=Path('events',digest+'.json').read_bytes()
        assert r.sha(entry)==digest
        record=r.parse(entry)
        assert record['checked']==stamp and record['task']==j['task'] and record['code']==j['code_at_refresh']
        assert record['incoming']['entry_sha256']==j['entry']
    live=r.read(review=r.verified)
    assert live['state']=='diagnostic' and live['entry_sha256']==j['entry']
    proof=dict(checked=datetime.now(timezone.utc).isoformat(),batch_id=j['batch_id'],task=j['task'],
               countercheck=r.sha(raw),manifest=rec['sha256'],events=ev,permitted=j['uses'],rank=False,current=False)
    dest=Path('joint-'+j['task'][:16]+'.json')
    if not dest.exists():
        with dest.open('x') as f:json.dump(proof,f,indent=2)
    assert r.parse(dest.read_bytes())['events']==ev
    print(dest,r.sha(dest.read_bytes()),'4/4 events, 2/2 lines, diagnostic use only')
