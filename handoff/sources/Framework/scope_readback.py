import receipt as r, clocks,formula,json
from pathlib import Path
from datetime import timezone
with r.shared():
    own=r.raw_file(r.ROOT,'Framework/01-scope-v1.md')
    upstream=r.raw_file(r.ROOT,'Data/02-scope-v1.md')
    assert r.sha(own)=='7e4d4c9d53c273c3e95dece92952bbd9590350e05e3a9d12581205b122494fe6'
    assert r.sha(upstream)=='cfa2d3e1a4adfde5d2b3ae73da5845a87e02d6c7da9366e0bf34e8403518d0ec'
    assert r.sha(own) in upstream.decode()
    cal=clocks.schedule()
    evidence={}
    for line,day,rule in [('long','2020-10-30','momentum_12_1'),('short','2020-11-25','roc10_trend')]:
        win=clocks.window(line,day,cal)
        dates=list(clocks.inputs(dict(**win,line=line),cal))
        assert len(dates)==(12 if line=='long' else 11)
        utc={k:clocks.local(win[k]).astimezone(timezone.utc).isoformat() for k in ('cutoff','signal','action','end')}
        assert utc['signal']==('2020-10-30T20:00:01+00:00' if line=='long' else '2020-11-27T18:00:01+00:00')
        assert utc['action']==('2020-11-02T14:30:00+00:00' if line=='long' else '2020-11-30T14:30:00+00:00')
        assert utc['end']=='2020-12-01T14:30:00+00:00'
        plan=formula.config(rule)
        assert plan['definition'][3]==1 and plan['top_k']==20 and plan['basis'] in upstream.decode()
        evidence[line]=dict(plan=plan,local=win,utc=utc,sessions=dates,actual_signal=None)
    out=dict(schema='01-scope/1',framework=r.sha(own),data=r.sha(upstream),calendar=clocks.PIN,
       status='design_only',historical_picks=False,current=False,positions=False,automatic_refresh=False,lines=evidence)
    raw=json.dumps(out,sort_keys=True,indent=2).encode()
    target=Path('scope-readback-v1.json')
    if not target.exists():
        with target.open('xb') as f:f.write(raw)
    assert target.read_bytes()==raw
    print(target,r.sha(raw))
