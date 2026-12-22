import tempfile,threading,http.client,json,secrets,sys,subprocess,os
from pathlib import Path
import portal,holding_store as store
from contextlib import contextmanager
@contextmanager
def running(root):
    with portal.HTTPServer(('127.0.0.1',0),portal.Handler) as server:
        server.notes_dir=root
        t=threading.Thread(target=server.serve_forever,daemon=True)
        t.start()
        try:yield server.server_port
        finally:server.shutdown();t.join()
key=secrets.token_hex(32)
def send(op,revision=None,status=200,foreign=False,token=key,**changes):
    c=http.client.HTTPConnection('127.0.0.1',port,timeout=5)
    origin='http://127.0.0.1:'+str(port+int(foreign))
    payload=dict(op=op,**changes)
    if revision is not None:payload['revision']=revision
    c.request('POST','/holdings',json.dumps(payload),{'Origin':origin,'Content-Type':'application/json','X-Local-Notes':token})
    result=c.getresponse()
    assert result.status==status,(op,result.status)
    raw=result.read()
    c.close()
    return json.loads(raw) if status==200 else None
def exercise():
    global port
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
        root=Path(tmp)
        a=dict(line='long',id='PAPER-14')
        b=dict(a,line='short')
        c=dict(b,id='Paper:001')
        with running(root) as port:
            assert send('read')['items']==[]
            send('read',foreign=True,status=403)
            send('read',token='REDACTED',status=400)
            v=send('add',0,items=[a,b,dict(a,id='paper-14')])
            assert v['items']==[a,b] and v['changed']==2
            assert send('add',1,items=[a])['revision']==1
            send('add',0,items=[c],status=409)
            send('add',1,items=[c,dict(a,id='!')],status=400)
            send('edit',1,old=a,new=b,status=400)
            assert send('edit',1,old=a,new=c)['items']==[c,b]
            assert not send('read',token=secrets.token_hex(32))['items']
            assert send('remove',2,old=b)['items']==[c]
        script="import sys,holding_store as s;from pathlib import Path;d=s.save(sys.stdin.read(),{'op':'read'},Path(sys.argv[1]));assert len(d['history'])==3 and d['revision']==3 and len(d['items'])==1"
        subprocess.run([sys.executable,'-B','-c',script,tmp],input=key,text=True,check=True)
        with running(root) as port:
            assert send('read')['items']==[c]
            send('purge',3,confirm=False,status=400)
            assert send('purge',3,confirm=True)==dict(items=[],history=[],revision=4,changed=0)
            send('add',3,items=[c],status=409)
            assert not send('read')['items']
            assert (root/'private/holdings.sqlite3').stat().st_mode&0o077==0
    print('local notes: dedup, per-line keys, edit, delete, persistence across processes, isolation, hostile origin, conflict, atomic rejection and purge passed')
if __name__=='__main__':exercise()
