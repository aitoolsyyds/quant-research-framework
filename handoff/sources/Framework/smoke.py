import portal as p
from threading import Thread
import http.client,json
with p.HTTPServer(('127.0.0.1',0),p.Handler) as server:
    t=Thread(target=server.serve_forever,daemon=True)
    t.start()
    def get(path):
        c=http.client.HTTPConnection(*server.server_address,timeout=15)
        c.request('GET',path,headers={'X-MVP':'1'})
        r=c.getresponse()
        b=r.read()
        c.close()
        assert r.status==200
        return json.loads(b) if path!='/' else b
    try:
        assert get('/')==p.Path('index.html').read_bytes()
        fresh=get('/refresh')
        assert fresh['status']=='verified' and fresh['current']=='unavailable'
        other=get('/refresh')
        assert fresh['task']==other['task'] and fresh['checked']!=other['checked']
        assert fresh['display_digest']!=other['display_digest'] and fresh['version_key']==other['version_key']
        h=get('/history')
        for x in (fresh,other):
            same=[e for e in h if e['checked']==x['checked'] and e['task']==x['task']]
            assert len(same)==1 and same[0]['integrity']=='verified'
            assert same[0]['display_digest']==x['display_digest']==p.versions.display_digest(x)
            assert same[0]['audit']['issuer_digest']==x['issuer_digest']==p.digest(p.versions.encode(x['issuer']))
            assert 'issuer' not in same[0] and x['issuer']['state'] in ('observation','unavailable')
            assert same[0]['audit']['research_meta']==x['research_meta']==p.historical.metadata(x['research'])
            assert set(x['research'])=={'long','short','long_quality','short_reversal'} and 'research' not in same[0]
            assert all(not v['rows'] and v['candidate_count'] is None for v in x['research'].values())
            assert all(same[0][k]==x[k] for k in ('status','release_state','version_key','code'))
        print('interleaved HTTP refresh, exact history and version verified',fresh['checked'],other['checked'])
        restored=p.Reader(persist=True)
        assert restored.last['long']==other['lines']['long']['last'] and len(restored.history)==2
        seen=set()
        for name in ['momentum_12_1','gross_profit_assets','roc10_trend','roc10_reversal']:
            for case in ['normal','risk_gap','missing','empty','withdraw','expired','changed','late','ineligible']:
                data=get('/example/'+name+'/'+case)
                assert len(data['rows'])==(20 if case in ('normal','risk_gap') else 0)
                follow=data['follow']
                assert follow['rule']==name and follow['current'] is False
                assert follow['counts']==({'续持':17,'退出':2,'待核':1} if data['rows'] else {'续持':0,'退出':0,'待核':20})
                assert len(follow['rows'])==20 and follow['version']==data.get('version')
                seen.add((name,case))
        assert len(seen)==36
        print('HTTP page refresh history restart demo',len(seen),'/36',fresh['task'],fresh['checked'])
    finally:
        server.shutdown()
        t.join()
