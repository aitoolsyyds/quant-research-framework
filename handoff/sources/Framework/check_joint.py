from pathlib import Path
import json,receipt as r,versions
with r.shared():
    for name in ('personal','diagnostics'):
        raw=r.raw_file(r.ROOT,'Data/readback-'+name+'-01.json')
        j=r.parse(raw)
        key=j['task'][:16]
        rec=Path('02-'+name+'-receipt-'+key+'.json').read_bytes()
        b=r.parse(Path('02-'+name+'-browser-'+key+'.json').read_bytes())
        browser={x['checked']:x['sha256'] for x in b.pop('browser_events')}
        assert r.sha(rec)==j['receipt'] and r.parse(rec)==b and all(b[k]==v for k,v in j['checked_fields'].items())
        assert not any(j[k] for k in ('current','positions','rank')) and set(b['refresh'])==set(j['events'])-set(j['browser_events'])
        assert not j['browser_events'] or j['browser_events']==browser
        ev={**j['events'],**browser}
        assert len(ev)==4
        for t,pin in ev.items():
            data=Path('events',pin+'.json').read_bytes()
            event=r.parse(data)
            assert r.sha(data)==pin and event['task']==j['task'] and event['checked']==t
            assert versions.verify(event,versions.area())=='verified'
            assert event['code']==b['program'] and event['version_key']==b['version']
        out=dict(batch_id=b['batch_id'],task=b['task'],counter=r.sha(raw),manifest=j['sha256'],events=ev,
                 counter_events=len(set(j['events'])|set(j['browser_events'])),current=False,rank=False)
        target=Path('joint-'+name+'-'+key+'.json')
        if not target.exists():
            with target.open('x') as f:json.dump(out,f,indent=2)
        assert r.parse(target.read_bytes())==out
        print(target,r.sha(target.read_bytes()),out['counter_events'])
