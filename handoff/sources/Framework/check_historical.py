"""Use ephemeral isolated copies only. No approved release is created by this test."""
import portal, rules, demo, historical as h,receipt as r
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from copy import deepcopy

samples={}
assert not h.APPROVED
for rule in rules.RULES:
    with patch.object(demo,'rank',wraps=rules.rank) as cap:
        fixture=demo.example(rule,'normal')
        p,_,pin,now,ids=cap.call_args.args
    line=p['line']
    assert h.screen(line,rule)['candidate_count'] is None
    assert not rules.rank(p,rule,dict(pin,purpose=h.PURPOSE),now,ids)['rows']
    with TemporaryDirectory(dir=Path.cwd()) as tmp,patch.object(r,'ROOT',Path(tmp)),patch.object(h,'APPROVED',{}):
        base=Path(tmp)
        def put(path,data):
            f=base/path
            f.parent.mkdir(exist_ok=True,parents=True)
            f.write_bytes(data)
            return dict(path=path,sha256=r.sha(data))
        for path,key in h.SCOPE.items():put(path,(Path.cwd().parent/path).read_bytes())
        def write(obj):
            data=rules.canon(obj)
            return put('Framework/reviews/'+r.sha(data)+'.json',data)['sha256']
        import universe_cases
        sources={}
        review=dict(line=line,rule=rule,batch=p['snapshot'],purpose=h.PURPOSE,publisher=sources,
            basis=rules.formula.BASIS[rule],actual_available=p['cutoff'],completed=now,
            owners={v['id']:r.sha(rules.canon(v)) for v in p['rows']},packet=write(p),
            until='2099-01-01T00:00:00Z',**{'from':'2000-01-01T00:00:00Z'})
        universe_cases.publish(p,review,put)
        def read(**delta):
            h.APPROVED[line,rule]=write(dict(review,**delta))
            return h.screen(line,rule)
        def stopped(x):
            assert not x['rows'] and not x['hold'] and not x['current'] and x['candidate_count'] is None
        good=read()
        universe_cases.exercise(p,review,put,read,stopped,good,write)
        import approval_cases
        approval_cases.exercise(lambda:h.screen(line,rule),good,h.APPROVED,(line,rule),h,review['until'])
        batch=h.manual()
        key=next(k for k,pair in h.METHODS.items() if pair==(line,rule))
        assert batch[key]==dict(good,line=line,rule=rule)
        assert all(v['candidate_count'] is None for k,v in batch.items() if k!=key)
        import risk_cases
        checked=risk_cases.exercise(h,p,review,good,write,put,read,stopped)
        samples[key]=dict(checked,line=line,rule=rule)
        assert read()==good
        assert len(good['rows'])==20 and not good['current'] and good['selection']=='historical'
        assert [(v['id'],v['score'],v['raw']) for v in good['rows']]==[(v['id'],v['score'],v['raw']) for v in fixture['rows']]
        for k,v in [('batch','other'),('purpose','diagnostic_only'),('line','other'),('basis','other'),
                    ('until','2010-01-01T00:00:00Z'),('actual_available',now),('completed',p['action']),('owners',{})]:
            stopped(read(**{k:v}))
        for name in ('pointer','manifest','rights','counter','original'):
            path=base/('Data/original' if name=='original' else sources[name]['path'])
            original=path.read_bytes()
            path.write_bytes(b'revoked')
            stopped(read())
            path.write_bytes(original)
            assert read()==good
        swap=deepcopy(p)
        a,b=swap['rows'][:2]
        a['id'],b['id']=b['id'],a['id']
        stopped(read(packet=write(swap)))
        stopped(read(packet=write(swap),owners={v['id']:r.sha(rules.canon(v)) for v in swap['rows']}))
        old=rules._evaluate
        def revoke(*args):
            result=old(*args)
            (base/'Data/rights').write_bytes(b'revoked')
            return result
        with patch.object(rules,'_evaluate',revoke):stopped(read())
        assert h.screen(line,rule)['candidate_count'] is None
        print(rule,'isolated mapping, ownership, 5 dependency withdrawals, timing, recovery, empty, mid-ranking change and 6 rank/risk approval commit cases verified')
assert not h.APPROVED

import sys
if '--emit-fixtures' in sys.argv:
    assert not h.APPROVED and samples.keys()==h.METHODS.keys()
    print(rules.canon(dict(research=samples,research_meta=h.metadata(samples))).decode('ascii'))
