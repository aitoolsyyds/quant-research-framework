import portal,demo,formula,filing,receipt
from decimal import Decimal
from unittest.mock import patch
from rules import rank
for rule,(a,b,offset,direction,unit) in formula.RULES.items():
    basis=formula.BASIS[rule]
    fields={a:110,b:100}
    assert formula.evaluate(rule,fields,unit,basis)==Decimal('1.1')-offset
    for values,u,k in [(fields,'pct',basis),(fields,unit,'wrong'),({**fields,'future':1},unit,basis),
                       ({a:10,b:0},unit,basis),({a:'Infinity',b:1},unit,basis)]:
        try:formula.evaluate(rule,values,u,k)
        except ValueError:pass
        else:raise AssertionError(rule)
    with patch.object(demo,'rank',wraps=rank) as capture:
        base=demo.example(rule,'normal')
        data,_,pin,now,ids=capture.call_args.args
    for count in (1,5,10,20):
        result=rank(data,rule,dict(pin,top_k=count),now,ids)
        assert result['configuration']['top_k']==count
        assert [r['id'] for r in result['rows']]==[r['id'] for r in base['rows'][:count]]
        assert sum(v.startswith('续持') for v in result['hold'].values())==count
        assert sum(v.startswith('退出') for v in result['hold'].values())==22-count
        assert result['version']!=base['version']
    for bad in [0,-1,21,False,3.5]:
        out=rank(data,rule,dict(pin,top_k=bad),now,ids)
        assert not out['rows'] and set(out['hold'].values())=={'待核'}
with receipt.shared(),patch.object(formula,'evaluate',wraps=formula.evaluate) as spy:
    status,rows=filing.read()
    assert status['state']=='fields_only' and len(rows)==spy.call_count==2
print('4 formula definitions, 20 invalid inputs, 16 size/hold checks, 20 invalid sizes, two actual filings without ranking')
