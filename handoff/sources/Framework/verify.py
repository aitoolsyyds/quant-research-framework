import portal as p
from pathlib import Path
import json, sys, threading, http.client
from unittest.mock import patch
F=p.ROOT/'Windows-Framework'
r=json.loads(p.checked(F/'370-registration.json','c7c2f8f3132f07f1fe03b5798d97f127543f5c5718a4660343e46b934d437192'))
pin=r['plan']
trials=[]
for name in ['370-plan','232-plan','24-registration']:
    plan=json.loads(p.checked(F/(name+'.json'),pin))
    trials.extend(plan['trials'])
    pin=plan.get('prior')
print('trials',len(trials),sum(len(t['parts'])==1 for t in trials))
m=json.loads((F/'01-map.json').read_bytes())
cases={k:v for row in m['mapping']['rows'] for k,v in row['tests'].items()}
assert len(cases)==444 and sum(v=='历史Windows隔离通过' for v in cases.values())==441
assert len(m['mapping']['rows'])==148 and all(row['original']['formal']=='unverified' for row in m['mapping']['rows'])
assert not m['uses']['eligible'] and len(m['uses']['pending'])==5
print('historical 441/444, formal 0/148, uses 0/5')
p.reader=p.Reader()
server=p.HTTPServer(('127.0.0.1',0),p.Handler)
thread=threading.Thread(target=server.serve_forever,daemon=True)
thread.start()
def get(path):
    conn=http.client.HTTPConnection(*server.server_address,timeout=8)
    conn.request('GET',path,headers={'X-MVP':'1'})
    res=conn.getresponse()
    body=res.read()
    conn.close()
    assert res.status==200
    return body
try:
    assert get('/')==Path('index.html').read_bytes()
    a=json.loads(get('/refresh'))
    b=json.loads(get('/refresh'))
    assert a['status']=='verified' and a['versions']==b['versions'] and len(a['versions'])==2
    assert a['current']=='unavailable' and not a['candidates'] and a['hold']=='pending'
    print('HTTP verified',a['versions'])
    original=p.reader.load
    def one(line):
        if line=='short': raise FileNotFoundError()
        return original(line)
    with patch.object(p.reader,'load',one):
        partial=json.loads(get('/refresh'))
        assert partial['status']=='partial' and 'archive' not in partial['lines']['short']
    with patch.object(p.reader,'load',side_effect=OSError()):
        failed=p.reader.refresh('isolated_timer')
        assert failed['status']=='failed' and failed['lines']['long']['last']
    with patch.object(p.Path,'read_bytes',return_value=b'changed'):
        assert p.reader.refresh()['status']=='failed'
    repaired=p.reader.refresh('isolated_timer')
    assert repaired['status']=='verified' and repaired['versions']==a['versions']
    print('partial, device loss, changed bytes, retry, dedup verified')
finally:
    server.shutdown()
    thread.join()
    server.server_close()
from demo import example,RULES
for name in RULES:
    normal=example(name,'normal')
    assert len(normal['rows'])==20 and sum('退出' in v for v in normal['hold'].values())==2
    for case in ('missing','empty','withdraw','changed','expired','late','ineligible'):
        assert not example(name,case)['rows']
print('demo 4 x 8 verified')
