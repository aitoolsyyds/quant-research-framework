import receipt as r,versions,json,coverage02
from pathlib import Path
with r.shared():
    raw=r.raw_file(r.ROOT,'Data/joint-01.json')
    joint=r.parse(raw)
    assert not any(joint[k] for k in ['active_schedule','current_picks','historical_signal','main_portal_verified'])
    cache={}
    for k,pin in joint['pins'].items():coverage02.source(k,pin,cache)
    summary={}
    for name,j in {**joint['prior'],**joint['receipts']}.items():
        task=j['task'][:16]
        if name in joint['prior']:
            path=Path('joint-'+('sec-' if name=='sec' else '')+task+'.json')
            assert r.sha(path.read_bytes())==j['receiver_joint_sha256']
            events=r.parse(path.read_bytes())['events']
        else:
            for k,pin in j['receiver_files'].items():coverage02.source(k,pin,cache)
            source=Path('02-'+name+'-receipt-'+task+'.json').read_bytes()
            local=r.parse(source)
            assert r.sha(source)==j['receipt'] and local['task']==j['task']
            assert all(local[k]==v for k,v in j['checked_fields'].items())
            assert not any(j[k] for k in ('current','rank','positions'))
            events=j['events']
            assert len(j['browser_events'])==2 and set(j['browser_events'])|set(local['refresh'])==set(events)
        assert len(events)==4
        for t,pin in events.items():
            data=Path('events',pin+'.json').read_bytes()
            event=r.parse(data)
            assert event['task']==j['task'] and event['checked']==t and r.sha(data)==pin
            if name not in joint['prior']:
                assert event['version_key']==j['receiver_version'] and versions.verify(event,versions.area())=='verified'
        summary[name]=dict(task=j['task'],batch=j['batch_id'],manifest=j['sha256'],events=len(events))
    proof=dict(counter=r.sha(raw),uses=summary,current=False,rank=False,positions=False,formal=False)
    dest=Path('joint-02-'+r.sha(raw)[:16]+'.json')
    if not dest.exists():
        with dest.open('x') as file:json.dump(proof,file,indent=2)
    assert r.parse(dest.read_bytes())==proof
    print(dest,len(summary),sum(x['events'] for x in summary.values()))
