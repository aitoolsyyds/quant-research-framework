import portal as p, main_route as m, tempfile,threading,http.client,json
from pathlib import Path
from unittest.mock import patch
with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp,p.HTTPServer(('127.0.0.1',0),p.Handler) as s:
    s.notes_dir=Path(tmp)
    t=threading.Thread(target=s.serve_forever,daemon=True)
    t.start()
    def get(path,status=200,local=True):
        c=http.client.HTTPConnection(*s.server_address,timeout=20)
        c.request('GET',path,headers={'X-MVP':'1'} if local else {})
        res=c.getresponse()
        assert res.status==status,(path,res.status)
        data=res.read()
        c.close()
        return data
    try:
        assert get(m.ROUTE)==m.asset('apps/web/research/customer.html')
        for name in ('selection.js','theme.css','desk.css'):
            assert get('/apps/web/research/'+name)==m.asset('apps/web/research/'+name)
        assert get('/apps/web/research/customer.js')==Path('selection_entry.js').read_bytes()
        get('/api/portal/selection',404,False)
        for path in ('/api/portal/orders','/apps/web/admin','/apps/web/','/apps/web/research/../../launch.py','/private/holdings.sqlite3'):
            get(path,404)
        with patch.dict(m.PINS,{'serve.py':'wrong'}):get(m.ROUTE,404)
        x=json.loads(get('/api/portal/selection'))
        y=json.loads(get('/refresh'))
        assert x['task']==y['task'] and x['version']==y['version_key']
        for k in ('long','short'):
            assert x['lines'][k]['history_only'].pop('checked')==x['checked']
            assert y['availability'][k]['history_only'].pop('checked')==y['checked']
        assert x['checked']<y['checked']
        assert x['current']==False and x['lines']==y['availability'] and x['freshness']==y['freshness']
        assert all(x['lines'][k]['candidate_count'] is None for k in ('long','short'))
        assert not any(k in x for k in ('archive_checks','reports','candidates','hold'))
        assert [x['freshness']['windows'][k]['timely'] for k in ('long','short')]==[0,8]
        with patch.object(m.versions,'verify',return_value='invalid'):
            get('/api/portal/selection',404)
        print('original selection route, assets, denial, drift, research handoff OK',x['task'],x['checked'],y['checked'])
    finally:
        s.shutdown()
        t.join()
