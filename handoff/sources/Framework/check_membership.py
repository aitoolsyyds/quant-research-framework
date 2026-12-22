"""Re-sign isolated observations to distinguish identity semantics from tampering."""
import portal, demo, copy
from rules import rank,canon,digest,RULES,when
from unittest.mock import patch
from datetime import timedelta
for rule in RULES:
    with patch.object(demo,'rank',wraps=rank) as spy:
        demo.example(rule,'normal')
        packet,_,receipt,now,held=spy.call_args.args
    def evaluate(changes):
        q=copy.deepcopy(packet)
        q['rows'][0]['membership'].update(changes)
        return rank(q,rule,dict(receipt,sha256=digest(canon(q))),now,held)
    cut=packet['cutoff']
    later=(when(cut)+timedelta(seconds=1)).isoformat()
    for field,value in [('start',later),('until',cut),('until',None),('ticker','REUSED'),('id',held[1]),
                         ('type','bond'),('market','XNYS'),('received',later),('available',later),
                         ('public',later),('status','delisted'),('status','transferred'),('snapshot','other'),
                         ('source',''),('start','2018-01-01'),('unknown',1)]:
        result=evaluate({field:value})
        assert not result['rows'] and held[0] in result['rejected'] and set(result['hold'].values())=={'待核'},field
    assert len(evaluate({'start':cut,'until':later})['rows'])==20
    print(rule,'16 negatives and [start,end) passed')
