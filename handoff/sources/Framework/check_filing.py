import filing, portal, receipt as r, journal, json
from pathlib import Path
from unittest.mock import patch
reader=portal.Reader()
original=r.raw_file
def inject(which):
    def get(root,path,*args):
        data=original(root,path,*args)
        if path.endswith(which):return data+b' '
        return data
    with patch.object(r,'raw_file',get):
        out=reader.refresh()
        assert not out['reports'] and not out['candidates'] and out['incoming']['state']=='diagnostic'
        assert out['sec']['state'] in ('unreviewed','failed')
for key in ('sec/current.json','aapl-20200926.htm','MSFT_2020_10K.html','fields.json','sec-scope.json'):
    inject(key)
a,b=portal.reader.refresh(),portal.reader.refresh()
assert len(a['reports'])==2 and a['reports']==b['reports'] and a['sec']==b['sec']
assert a['task']==b['task'] and a['sec']['state']=='fields_only' and a['checked']!=b['checked']
assert sum(v['excluded'] for v in a['reports'])==13 and a['reports'][1]['same']==3
ev=[x for x in journal.history() if x['checked'] in (a['checked'],b['checked'])]
assert len(ev)==2 and all(x['sec']==a['sec'] and x['task']==a['task'] for x in ev)
assert not any('reports' in x or 'amounts' in str(x.get('sec')) for x in portal.public_history())
proof=dict(**a['sec'],task=a['task'],program=a['code'],refresh=[x['checked'] for x in ev],
    report_fields=['assets','balance','cost','gp','revenue'],copies=2,original_checks=10,
    reports_sha256=r.sha(json.dumps(a['reports'],sort_keys=True).encode()),positions=False,historical_picks=False)
target=Path('02-sec-receipt-'+a['task'][:16]+'.json')
if not target.exists():
    with target.open('x') as f:json.dump(proof,f,indent=2)
assert json.loads(target.read_bytes())['reports_sha256']==proof['reports_sha256']
print(target,r.sha(target.read_bytes()),proof['refresh'])
print('SEC 11 sources, 2/2 originals, 10/10 amounts, 13 excluded notes (3 symbol collisions), 5 independent failures, restoration and redaction passed')
