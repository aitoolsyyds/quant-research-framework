"""Exact cutoff order must not depend on ambient Decimal precision."""
from decimal import localcontext,Decimal
from unittest.mock import patch
import portal,demo,rules
for rule,(a,b,offset,direction,unit) in rules.RULES.items():
    with patch.object(demo,'rank',wraps=rules.rank) as spy:
        demo.example(rule,'normal')
        packet,_,pin,now,held=spy.call_args.args
    for i,row in enumerate(packet['rows']):
        row[a]='3' if i<19 else ('1' if i==21 else '2.00000000000000000000000000000'+str(i-18))
        row[b]='1'
        if direction<0:row[a]='1' if i<19 else ('3' if i==21 else '2.00000000000000000000000000000'+str(21-i))
    demo.attach_fixture(packet,rule)
    pin['sha256']=rules.digest(rules.canon(packet))
    for prec in (28,8,38):
        with localcontext() as ctx:
            ctx.prec=prec
            result=rules.rank(packet,rule,pin,now,held)
        assert result['rows'][19]['id']==held[20],(rule,prec,'cutoff rounded')
        assert result['hold'][held[19]].startswith('退出') and result['hold'][held[20]].startswith('续持')
        if prec==28:baseline=result
        assert result==baseline
    print(rule,'34 significant digits, exact top-20, invariant at 3 ambient precisions')
