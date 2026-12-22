from copy import deepcopy
from unittest.mock import patch
import portal,continuity as c,rules,demo

for rule,(a,b,offset,direction,unit) in rules.RULES.items():
    with patch.object(c,'compare',wraps=c.compare) as spy:
        good=demo.example(rule,'normal')['follow']
        _,prior,old,packet,new,at=spy.call_args.args
    assert not good['current'] and good['counts']=={'续持':17,'退出':2,'待核':1}
    assert c.compare(rule,prior,old,packet,new,at)==good
    for boundary in (packet['cutoff'],packet['expires']):
        unavailable=c.compare(rule,prior,old,packet,new,boundary)
        assert unavailable['counts']['待核']==20 and all(v['rank'] is None for v in unavailable['rows'])
    for fault in ('line','rule','same_version','stale_previous','prior_swap','new_swap','timing','decision','owner'):
        prev,x,p,y=deepcopy((prior,old,packet,new))
        first=next(v['id'] for v in good['rows'] if v['decision']=='续持')
        if fault=='line':prev['line']='other'
        if fault=='rule':y['configuration']['rule']='other'
        if fault=='same_version':y['version']=x['version']
        if fault=='stale_previous':prev['observed']='2018-01-04'
        if fault=='prior_swap':x['rows'][0]['id'],x['rows'][1]['id']=x['rows'][1]['id'],x['rows'][0]['id']
        if fault=='new_swap':p['rows'][0]['id'],p['rows'][1]['id']=p['rows'][1]['id'],p['rows'][0]['id']
        if fault=='timing':y['hold_evidence'][first]['cutoff']=p['action']
        if fault=='decision':y['hold'][first]='退出'
        if fault=='owner':y['hold_evidence'][first]['evidence']='0'*64
        try:c.compare(rule,prev,x,p,y,at)
        except ValueError:pass
        else:raise AssertionError(fault)
    target=next(v['id'] for v in good['rows'] if v['decision']=='退出')
    revised=deepcopy(packet)
    row=next(v for v in revised['rows'] if v['id']==target)
    row[a]=row[b]*(2 if direction>0 else 0.5)
    demo.attach_fixture(revised,rule)
    def evaluate(p):
        return rules.rank(p,rule,dict(enabled=True,purpose='fixture',rule=rule,sha256=rules.digest(rules.canon(p))),at,p['ids'])
    changed=c.compare(rule,prior,old,revised,evaluate(revised),at)
    assert changed['prior_version']==good['prior_version'] and changed['version']!=good['version']
    winner=next(r for r in changed['rows'] if r['id']==target)
    assert winner['rank']==1 and winner['decision']=='续持'
    relabel=deepcopy(packet)
    row=next(v for v in relabel['rows'] if v['id']==target)
    row['ticker']=row['membership']['ticker']='RENAME'
    after=c.compare(rule,prior,old,relabel,evaluate(relabel),at)
    renamed=next(v for v in after['rows'] if v['id']==target)
    assert renamed['previous_ticker']!=renamed['ticker'] and renamed['decision']=='退出'
    print(rule,good['previous'],good['observed'],'17 kept, 2 dropped, 1 reused ticker pending, 2 time boundaries, 9 faults, revision and rename passed')
