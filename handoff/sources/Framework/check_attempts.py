"""One-shot manual HTTP diagnostics with interrupted acknowledgments."""
import portal,attempts,journal,http.client,json,threading,uuid,subprocess,sys
from unittest.mock import patch
def key():return uuid.uuid4().hex
def get(path,k,status=200):
    c=http.client.HTTPConnection(*server.server_address,timeout=60)
    c.request('GET',path,headers={'X-MVP':'1','X-MVP-Request':k})
    r=c.getresponse()
    body=r.read()
    c.close()
    assert r.status==status and b'private-error' not in body,(path,r.status)
    if status==200:return json.loads(body)
def lookup(k):
    x=get('/request/'+k,k)
    assert set(x)<={'task','state','request_id','checked','status'} and x['request_id']==k
    return x
a,b,c,d=keys=[key() for _ in range(4)]
with portal.HTTPServer(('127.0.0.1',0),portal.Handler) as server:
    t=threading.Thread(target=server.serve_forever,daemon=True)
    t.start()
    try:
        get('/refresh','../bad',503)
        get('/request/../bad',a,503)
        assert lookup(a)['state']=='unknown'
        with patch.object(portal.reader,'refresh',side_effect=OSError('private-error')):
            get('/api/portal/selection',a,404)
        assert lookup(a)['state']=='failed' and not lookup(a)['task']
        with patch.object(journal,'save',side_effect=OSError('private-error')):
            get('/refresh',b,503)
        assert lookup(b)['state']=='failed' and lookup(b)['task']
        save=journal.save
        def lost(event):
            save(event)
            raise OSError('private-error')
        with patch.object(journal,'save',side_effect=lost):
            get('/refresh',c,503)
        assert lookup(c)['state']=='recorded'
        with patch.object(portal.reader,'refresh',side_effect=AssertionError('duplicate')) as reader:
            get('/refresh',c,503)
            get('/api/portal/selection',b,404)
            reader.assert_not_called()
        y=get('/api/portal/selection',d)
        assert y['request_id']==d and y['task']==lookup(b)['task']==lookup(c)['task']==lookup(d)['task']
        assert not y['current']
        expected=[lookup(k) for k in keys]
    finally:
        server.shutdown()
        t.join()
out=subprocess.check_output([sys.executable,'-B','-c','import attempts,json,sys;print(json.dumps([attempts.lookup(k) for k in sys.argv[1:]]))',*keys])
assert json.loads(out)==expected
print('manual HTTP, invalid ID, absent, pre-task, pre-commit, lost acknowledgment, duplicates, recovery, independent restart OK',y['task'])
