from unittest.mock import patch
from decimal import Decimal
from copy import deepcopy
import portal,demo,rules,share_units as u
for invalid in ('','-0','-1','NaN','Infinity','1e300','1e-98','1.2.0',' ','1_000',None,1.2,True):
    try:u.shares(invalid,u.ADJUSTED)
    except ValueError:pass
    else:raise AssertionError('unexpected numeric acceptance')
for unit in (u.RAW,'shares',None):
    try:u.shares('0.0125',unit)
    except ValueError:pass
    else:raise AssertionError('units')
assert u.shares('100',u.RAW)==100
assert u.median20(['0']*9+['1.2e-12','2.3e-12']+['1']*9,u.ADJUSTED)==(Decimal('1.75e-12'),9)
for rule in ('momentum_12_1','roc10_trend','roc10_reversal'):
    with patch.object(demo,'rank',wraps=rules.rank) as cap:
        demo.example(rule,'normal')
        p,_,pin,now,held=cap.call_args.args
    def test(**changes):
        q=deepcopy(p)
        q['rows'][0]['window'][0].update(changes)
        return rules.rank(q,rule,dict(pin,sha256=rules.digest(rules.canon(q))),now,held)
    a=test()
    for value in ('1.0234','5.71e-12'):
        b=test(volume=value)
        assert b['version']!=a['version'] and b['hold']==a['hold'] and [x['id'] for x in b['rows']]==[x['id'] for x in a['rows']]
    for ch in [dict(volume_unit=u.RAW),dict(volume='0'),dict(volume=None),dict(volume='-1'),dict(volume=1.1),dict(version='wrong')]:
        x=test(**ch)
        assert not x['rows'] and set(x['hold'].values())=={'待核'}
print('exact adjusted and raw unit separation, fixed/exponents, median, zeros, absence, negative, float, revision and hold verified')
