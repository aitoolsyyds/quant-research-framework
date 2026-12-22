"""One-shot receiver crash, ambiguous result, local confirmation and retry."""
import os,sys,json,subprocess,tempfile
from pathlib import Path
import recovery_plan as rp

if len(sys.argv)>1:
    root,stamp,mode=sys.argv[1:]
    root=Path(root)
    seen=root/'calls'
    def receive(line,day,key):
        with seen.open('a') as f:
            f.write(key+'\n')
            f.flush()
            os.fsync(f.fileno())
        if mode=='kill':os._exit(72)
        if mode=='timeout':raise TimeoutError()
        return dict(kind='fixture',line=line,day=day,key=key,current=False)
    def lookup(line,day,key):
        assert key==seen.read_text().splitlines()[0]
        if mode=='lookup_error':raise OSError()
        return {'found':True,'absent':'absent','unknown':None,'conflict':False}.get(mode)
    rows=rp.tick(root,'2019-07-31T15:59:00-04:00','2019-07-31T'+stamp+'-04:00',
       powered=True,online=mode!='offline',enabled=mode!='stop',allowed={'short':mode!='revoked','long':False},
       limit=1,receive=receive,recheck=None if mode=='no_lookup' else lookup)
    print(json.dumps(next(r for r in rows if r['line']=='short')))
else:
    for failure,final in [('kill','found'),('kill','absent'),('timeout','found'),('timeout','absent')]:
        with tempfile.TemporaryDirectory(prefix='clock-test-',dir=Path.cwd()) as tmp:
            def run(stamp,mode):
                p=subprocess.run([sys.executable,'-B',__file__,tmp,stamp,mode],stdout=subprocess.PIPE,timeout=15)
                if mode=='kill':
                    assert p.returncode==72
                    return
                p.check_returncode()
                return json.loads(p.stdout)
            def calls():return (Path(tmp)/'calls').read_text().splitlines()
            run('16:00:01',failure)
            for i,(mode,status) in enumerate([('no_lookup','unresolved'),('offline','offline'),('revoked','revoked'),
                    ('stop','stopped'),('unknown','unresolved'),('lookup_error','unresolved'),('conflict','unresolved')],2):
                row=run('16:00:%02d'%i,mode)
                assert len(calls())==1 and row['status']==status and not row['visible'],(mode,len(calls()),row['status'])
            if final=='absent':
                assert run('16:00:30','absent')['status']=='backoff' and len(calls())==1
            result=run('16:00:31',final)
            assert result['visible'] and not result['current'] and result['status']=='verified'
            assert result['attempt']==len(calls())==(1 if final=='found' else 2)
            assert len(set(calls()))==1 and calls()[0]==result['release']
            assert run('16:00:32','found')['attempt']==result['attempt']
            assert not run('16:00:33','no_lookup')['visible']
            assert len(calls())==result['attempt']
            print(failure,final,' no replay during unknown/offline/revoked/stop, verified original or confirmed absence, no stale visibility OK')
