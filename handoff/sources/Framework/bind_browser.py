import json,receipt as r
from pathlib import Path
proof=json.loads(Path('02-receipt-6361a54c9bcdc85e.json').read_bytes())
with r.shared():
    events=[]
    for digest,utc in [('b72340d2619313edf728cdc419dce04f26dd9eb3d3b039cbbaab4d3417af1818','02:56:17.871842'),
                       ('80b94c24ab3f598ba227e3d91d7ce016689571c10b5433083e281a1b3470545e','02:56:33.049227')]:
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
    proof.update(browser_events=events,service_failure='cleared',browser_profile_verified=True)
    path=Path('02-browser-receipt-6361a54c9bcdc85e.json')
    if not path.exists():
        with path.open('x') as f:json.dump(proof,f,ensure_ascii=False,indent=2)
    assert json.loads(path.read_bytes())==proof
    print(path,r.sha(path.read_bytes()))
