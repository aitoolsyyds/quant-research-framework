"""02 published a clock proposal. This acknowledgment does not approve any data."""
from receipt import ROOT,shared,raw_file,sha
from clocks import schedule,window,local,PIN
import json
from pathlib import Path
from datetime import datetime,timezone
with shared():
    raw=raw_file(ROOT,'Data/data.md')
    first=raw.decode().split('**交接协议**')[0]
    assert sha(Path('01-release-contract.md').read_bytes()) in first
    records={}
    sessions=schedule()
    for row in first.splitlines():
        if not row.startswith(('| 长线','| 短线')):continue
        name,day,lock,action,coverage=[x.strip() for x in row.strip('|').split('|')]
        line={'长线 MOM12_1':'long','短线 ROC10':'short'}[name]
        expected=window(line,day,sessions)
        assert local(expected['signal']).strftime('%Y-%m-%d %H:%M:%S %Z')==lock
        assert local(expected['action']).strftime('%Y-%m-%d %H:%M %Z')==action
        assert expected['end']=='2020-12-01T09:30:00-05:00'
        assert line not in records
        records[line]=dict(clock=expected,declared_counts=list(map(int,coverage.split('/'))))
    assert set(records)=={'long','short'}
    assert raw_file(ROOT,'Data/data.md')==raw
    rec=dict(checked=datetime.now(timezone.utc).isoformat(),clock_proposal=sha(raw),
        scope='clock_only',calendar_sha256=PIN,records=records,current=False,approved_uses=[])
    path=Path('02-clock-review-'+sha(raw)[:12]+'.json')
    if not path.exists():
        path.write_text(json.dumps(rec,indent=2))
    saved=json.loads(path.read_bytes())
    assert saved['records']==records and saved['clock_proposal']==sha(raw)
    print(path,sha(path.read_bytes()),records)
