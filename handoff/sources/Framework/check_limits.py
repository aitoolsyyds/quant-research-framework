import recovery_plan as rp,receipt as r,clocks
from pathlib import Path
import tempfile,subprocess,json,sys
from datetime import timezone
if len(sys.argv)==1:
    with r.shared():
        raw=r.raw_file(r.ROOT,'Data/provider-boundary.json')
        assert r.sha(raw)=='e5eef190f2c14850bb616a7a05d344b9c7133186562007183450dab8cb3a6c5f'
        policy=r.parse(raw)
        assert not policy['access']['automatic_use_allowed'] and policy['recovery']['active_request_quota']==0
    t=clocks.local('2019-07-31T16:00:01-04:00')
    assert [int((clocks.local(rp.deadline(t,k))-t).total_seconds()) for k in range(1,7)]==policy['recovery']['backoff_demo_seconds']
    assert rp.deadline(t,1,'bad')==rp.deadline(t,1,'0')==rp.deadline(t,1,'-1')
    for header in ('125','Wed, 31 Jul 2019 20:02:06 GMT'):
        with tempfile.TemporaryDirectory(dir=Path.cwd(),prefix='clock-test-') as name:
            def run(stamp,mode):
                return json.loads(subprocess.check_output([sys.executable,'-B',__file__,name,stamp,mode,header]))
            assert run('16:00:01','no_budget')==['quota','quota']
            assert run('16:00:01','429')==['rate_limited','source_backoff']
            assert run('16:02:05','hold')==['source_backoff']*2
            assert run('16:02:06','no_budget')==['quota']*2
            assert run('16:02:06','ok')==['verified']*2
            assert run('16:03:00','hold')==['verified']*2
    print('isolated only: 429 delay and HTTP date, shared cooldown across lines and process restart, unknown quota hold, no duplicate calls')
else:
    folder,stamp,mode,header=sys.argv[1:]
    calls=[]
    def lookup(line,day,key):
        file=Path(folder)/(key+'.json')
        if not file.exists():return 'absent'
        return json.loads(file.read_text())==dict(kind='fixture',line=line,day=day,key=key,current=False)
    def record(proof):
        with (Path(folder)/(proof['key']+'.json')).open('x') as f:json.dump(proof,f)
        return proof
    def receive(line,day,key):
        calls.append(key)
        if mode=='429':raise rp.RateLimited(header)
        assert mode=='ok'
        return record(dict(kind='fixture',current=False,line=line,day=day,key=key))
    result=rp.tick(Path(folder),'2019-07-31T15:59:00-04:00','2019-07-31T'+stamp+'-04:00',powered=True,online=True,
        enabled=True,allowed=dict(long=True,short=True),limit=None if mode=='no_budget' else 2,receive=receive,recheck=lookup)
    assert len(calls)=={'ok':2,'429':1}.get(mode,0)
    print(json.dumps(sorted(x['status'] for x in result)))
