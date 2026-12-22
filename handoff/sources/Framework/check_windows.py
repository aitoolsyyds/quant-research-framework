"""Single changes with a fresh packet hash, to test semantics beyond byte integrity."""
import portal,demo,copy
from unittest.mock import patch
from rules import rank,canon,digest,RULES
for rule in RULES:
    with patch.object(demo,'rank',wraps=rank) as spy:
        result=demo.example(rule,'normal')
        packet,_,receipt,now,held=spy.call_args.args
    assert len(result['rows'])==20
    def evaluate(mutated):
        return rank(mutated,rule,dict(receipt,sha256=digest(canon(mutated))),now,held)
    if rule!='gross_profit_assets':
        field='window'
        cases=[('id','different'),('unit','USD'),('volume',0),('version','changed'),('action_status','unknown'),
               ('available','2020-12-31T23:59:00Z'),('public','2015-01-10T00:00:00Z'),
               ('received','2020-12-31T23:59:00Z'),('day','2015-07-04'),('adjusted',None),('return_next_day',1)]
        for case in ('missing','duplicate','out_of_order','endpoint'):
            edited=copy.deepcopy(packet)
            bars=edited['rows'][0][field]
            if case=='missing':bars.pop(3)
            if case=='duplicate':bars[3]=bars[4]
            if case=='out_of_order':bars[3],bars[4]=bars[4],bars[3]
            if case=='endpoint':bars[-1]['adjusted']+=1
            out=evaluate(edited)
            assert not out['rows'] and held[0] in out['rejected']
    else:
        field='filing'
        cases=[('id','wrong'),('period_end','2020-02-29'),('reported','2020-05-01T12:00:00Z'),
               ('received','2020-06-01T12:00:00Z'),('available','2021-01-01T12:00:00Z'),('accession',''),
               ('basis','quarter'),('currency','EUR'),('revision','new'),('assets',2),('gross_profit',3),('target',1)]
    for key,value in cases:
        edited=copy.deepcopy(packet)
        item=edited['rows'][0][field]
        if field=='window':item=item[4]
        item[key]=value
        out=evaluate(edited)
        assert not out['rows'] and held[0] in out['rejected'] and set(out['hold'].values())=={'待核'}
    restored=evaluate(packet)
    demo.attach_risk(restored,packet)
    assert restored['rows']==result['rows'] and restored['risk_version']==result['risk_version']
    print(rule,len(cases)+(4 if field=='window' else 0),'rejected and restored')
