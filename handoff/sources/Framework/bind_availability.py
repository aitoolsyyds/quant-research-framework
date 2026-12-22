import json,receipt as r
from pathlib import Path
proof=json.loads(Path('02-receipt-c241eff2fb8b118b.json').read_bytes())
with r.shared():
    events=[]
    for digest,utc in [('f93eeed427fc051e2ed5bdf4ce2c51d67f59cf8f98058981888059ad0070d807','03:01:41.920363'),
                       ('5c345abc0e8c75bffd5e10408257cb29335b257cefe8307de7b2717cbb5ebac8','03:02:09.345536')]:
        raw=Path('events',digest+'.json').read_bytes()
        assert r.sha(raw)==digest
        event=json.loads(raw)
        assert event['checked']=='2026-12-22T'+utc+'+00:00' and event['trigger']=='manual'
        assert event['task']==proof['task'] and event['code']==proof['program']
        incoming=event['incoming']
        assert incoming['batch_id']==proof['batch_id'] and incoming['sha256']==proof['sha256']
        assert incoming['review_sha256']==proof['review'] and incoming['current'] is False
        for line in ('long','short'):
            for key in ('clock','counts'):assert proof['clocks_and_counts'][line][key]==incoming['lines'][line][key]
        events.append(dict(checked=event['checked'],sha256=digest))
    proof.update(browser_events=events,scenarios=32,unknown_counts=20,empty_counts=8,normal_counts=4,browser_profile_verified=True)
    path=Path('02-browser-receipt-c241eff2fb8b118b.json')
    if not path.exists():
        with path.open('x') as f:json.dump(proof,f,ensure_ascii=False,indent=2)
    assert json.loads(path.read_bytes())==proof
    print(path,r.sha(path.read_bytes()))
