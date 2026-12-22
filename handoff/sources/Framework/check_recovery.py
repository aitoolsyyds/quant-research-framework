"""Independent processes, test-only fixed wall times, no real upstream requests."""
from pathlib import Path
import sys,subprocess,tempfile,json,sqlite3
from concurrent.futures import ThreadPoolExecutor
import recovery_plan as plan
if len(sys.argv)>1:
    folder,stamp,case=sys.argv[1:]
    def lookup(line,day,key):
        file=Path(folder)/(key+'.json')
        if not file.exists():return 'absent'
        return json.loads(file.read_text())==dict(kind='fixture',line=line,day=day,key=key,current=False)
    def record(proof):
        with (Path(folder)/(proof['key']+'.json')).open('x') as f:json.dump(proof,f)
        return proof
    def synthetic(line,day,key):
        if case=='fault':raise TimeoutError()
        proof=dict(line=line,day=day,key=key,current=False,kind='fixture')
        if case=='wrong':return dict(proof,line='other')
        return record(proof)
    print(json.dumps(plan.tick(Path(folder),'2019-07-31T15:59:00-04:00',stamp,powered=case!='off',
        online=case!='offline',enabled=case!='stopped',allowed=dict(long=case!='revoked',short=True),
        limit=1 if case=='limited' else 5,receive=synthetic,recheck=lookup)))
else:
    with tempfile.TemporaryDirectory(prefix='clock-test-',dir=Path.cwd()) as tmp:
        def run(t,case='ok',day='2019-07-31'):
            return json.loads(subprocess.check_output([sys.executable,'-B',__file__,tmp,day+'T'+t+'-04:00',case]))
        def states(rows):return sorted(x['status'] for x in rows)
        assert not run('16:00:00')
        assert not run('16:00:02','off') and states(run('16:01:00','offline'))==['offline']*2
        assert states(run('16:01:01','fault'))==['failed']*2
        assert states(run('16:01:29'))==['backoff']*2
        assert states(run('16:01:31','wrong'))==['failed']*2
        assert states(run('16:02:30'))==['backoff']*2
        assert states(run('16:02:31','limited'))==['quota','verified']
        with ThreadPoolExecutor(2) as pool:
            results=list(pool.map(run,['16:02:32']*2))
        assert results[0]==results[1] and states(results[0])==['verified']*2
        assert all(x['attempt']==3 and not x['current'] for x in results[0])
        assert states(run('16:03:00','revoked'))==['revoked','verified']
        assert states(run('16:04:00','stopped'))==['stopped']*2
        after=run('16:05:00')
        assert [x['release'] for x in after]==[x['release'] for x in results[0]]
        late=run('09:30:00',day='2019-08-01')
        assert states(late)==['missed_action']*2 and all(not x['visible'] for x in late)
        missed=run('16:02:00',day='2019-08-05')
        assert sum(x['line']=='long' for x in missed)==1 and sum(x['line']=='short' for x in missed)==4
        assert len({x['day'] for x in missed if x['line']=='short'})==4
        assert states(missed)==['expired','expired','missed_action','missed_action','verified']
        db=sqlite3.connect(Path(tmp)/'simulation.sqlite3')
        # Restoration reads the original receipt without a fourth attempt.
        assert db.execute("select count(*) from log where status='receiving' and attempt=3").fetchone()[0]==2
        assert db.execute("select count(*) from log where status='verified' and attempt=3").fetchone()[0]==4
        assert db.execute("select max(attempt) from log").fetchone()[0]==3
        db.close()
        print('2019 07/31–08/05: 1 monthly + 4 daily slots, restart, timeouts, 30/60s backoff, offline, revoked, quota, duplicate workers, stale and stop verified')
