"""Run the old and new in-memory boundary over identical public synthetic input."""
from pathlib import Path
from importlib.util import spec_from_file_location,module_from_spec
from dataclasses import asdict
from unittest.mock import patch
import sys

ROOT=Path(__file__).resolve().parent.parent
NEW=ROOT/'C_技术77原生起点出处绑定修复_v131'
OLD=ROOT/'C_技术77真实原生起点独立候选准备_v129'

def load(path, name):
    m=module_from_spec(spec_from_file_location(name,path))
    sys.modules[name]=m
    m.__spec__.loader.exec_module(m)
    return m

sys.path.insert(0,str(NEW))
fixture=NEW/'test_public.py'
public=fixture.read_text().split('\nrows=fixture()',1)[0]
ns={'__file__':str(fixture)}
exec(compile(public,str(fixture),'exec'),ns)
new=ns['a']
old=load(OLD/'adapter.py','_c129_reproduction')
scope=ns['e']
rows=ns['fixture']()
obs,opens=ns['normalized'](rows)
api=ns['api']
original=api.engine.recursive.evaluate
def missing_seed(*args,**kw):
    r=original(*args,**kw)
    for row in r:row['seed_identity']=None
    return r
prefix=(ns['cal'],obs,opens,ns['prov'],[ns['apps'][-1]],ns['rids'])
with patch.object(api.engine.recursive,'evaluate',missing_seed):
    legacy=old.run(api,old.Boundary(**asdict(scope)),*prefix)
    assert any(x['status']=='FINITE' and x['seed_identity'] is None for x in legacy)
    try:new.run(api,scope,*prefix)
    except ValueError as e:assert str(e)=='EARLIEST_PREFIX_IDENTITY_WITHOUT_RESET'
    else:raise AssertionError('new adapter accepted an evaluated row without seed')
print('Old C129 omission reproduced using synthetic mocked engine return; C131 refused before output')
