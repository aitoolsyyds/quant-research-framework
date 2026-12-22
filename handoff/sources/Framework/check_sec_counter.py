import receipt as r, versions, filing, json
from pathlib import Path
with r.shared():
    raw=r.raw_file(r.ROOT,'Data/readback-sec-01.json')
    d=r.parse(raw)
    v=d['verification']
    task=v['task'][:16]
    rec=Path('02-sec-receipt-'+task+'.json').read_bytes()
    proof=r.parse(rec)
    browser=r.parse(Path('02-sec-browser-'+task+'.json').read_bytes())
    pairs=browser.pop('browser_events')
    assert proof==browser and r.sha(rec)==v['receipt_sha256']
    assert proof['reports_sha256']==v['receipt_payload']
    assert proof['original_checks']==v['checked_amounts']==10 and proof['report_fields']==v['checked_fields']
    scope,reports=filing.read()
    assert scope==v['scope'] and scope['rank']==scope['current']==False
    assert r.sha(json.dumps(reports,sort_keys=True).encode())==v['receipt_payload']
    assert d['scope']['ranking_allowed']==False and d['scope']['debt_same_ticker']==3
    events={**v['events'],**{x['checked']:x['sha256'] for x in pairs}}
    assert set(v['events'])==set(proof['refresh']) and len(events)==4
    for stamp,pin in events.items():
        f=Path('events',pin+'.json').read_bytes()
        e=r.parse(f)
        assert r.sha(f)==pin and e['checked']==stamp and e['task']==v['task']==proof['task']
        assert e['sec']==scope and e['code']==proof['program'] and versions.verify(e,versions.area())=='verified'
    joint=dict(task=v['task'],events=events,scope=scope,readback=r.sha(raw),receipt=r.sha(rec),upstream_cases=len(d['mutations']))
    out=Path('joint-sec-'+task+'.json')
    if not out.exists():
        with out.open('x') as stream:json.dump(joint,stream,indent=2)
    assert r.parse(out.read_bytes())==joint
    print(out,r.sha(out.read_bytes()),len(events),len(d['mutations']))
