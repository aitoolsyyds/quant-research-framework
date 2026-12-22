import portal, demo, risk_window as risk
from copy import deepcopy
from unittest.mock import patch
from decimal import Decimal
from clocks import schedule
cal=schedule()
for rule in demo.RULES:
    with patch.object(risk,'inspect_row',wraps=risk.inspect_row) as spy:
        normal=demo.example(rule,'normal')
        row,packet,_,rec=spy.call_args_list[0].args
    gap=demo.example(rule,'risk_gap')
    def ranks(obj):
        return [(x['id'],x['score'],x['rank'],x['reason']) for x in obj['rows']]
    assert ranks(normal)==ranks(gap) and normal['hold']==gap['hold'] and normal['version']==gap['version']
    assert normal['risk_version']!=gap['risk_version']
    def assess(bars,renew=True):
        proof=deepcopy(rec)
        if renew:proof['pins'][row['id']]=risk.key(bars)
        result=risk.inspect_row(dict(row,risk=bars),packet,cal,proof)
        assert not result['rank_input'] and not result['execution']
        return result
    bars=deepcopy(row['risk'])
    for bar in bars:bar.update(high=102,low=98,close=100,shares=1)
    assert assess(bars,False)['natr_pct'] is None
    assert assess(bars)['natr_pct']=='4.0000'
    bars[-1].update(high=114,low=110,close=112,shares=0)
    expected=format((Decimal(4)*13+14)/14/112*100,'.4f')
    result=assess(bars)
    assert result['natr_pct']==expected and result['zero_days']==1
    for k,v in [('rights','no'),('id','other'),('action','split'),('version','other'),('day',bars[0]['day']),
                ('public',packet['action']),('received',packet['action']),('available',packet['action']),('future_return',1)]:
        bad=deepcopy(bars)
        bad[-1][k]=v
        result=assess(bad)
        assert result['natr_pct'] is None and result['median_shares'] is None,k
    for k,v in [('basis','full'),('unit','CAD'),('high',90),('low',0),('close',None)]:
        bad=deepcopy(bars)
        bad[-1][k]=v
        result=assess(bad)
        assert result['natr_pct'] is None and result['median_shares']==1,k
    assert assess(bars[-15:])['natr_pct'] is None
    assert assess(bars[1:])['natr_pct'] is None and assess(bars[1:])['median_shares']==1
    assert assess(row['risk'])==normal['rows'][0]['risk_detail']
    print(rule,len(bars),'sessions, constant, opening gap, zero volume, revocation, time, drift, no reset, restore and rank invariance verified')
