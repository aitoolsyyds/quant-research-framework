import portal
from rules import *
import copy
from demo import attach_fixture
now='2019-04-30T16:02:00-04:00'
for rule,(a,b,offset,direction,unit) in RULES.items():
    ids=['EX%02d'%n for n in range(22)]
    t='2019-04-30T16:00:00-04:00'
    rows=[dict(id=s,ticker=s,market='XNAS',type='common',qualified=True,received=t,public=t,
        risk=None,liquidity='未知',issues=[],unit=unit,version='fixture',**{a:i+1,b:10}) for i,s in enumerate(ids)]
    packet=dict(line='long' if rule in BOARDS['long'] else 'short',snapshot='fixture',ids=ids,rows=rows,
        observed='2019-04-30' if rule in BOARDS['long'] else '2019-04-29',
        first='2018-04-30' if rule in BOARDS['long'] else '2019-04-12',
        last='2019-03-29' if rule in BOARDS['long'] else '2019-04-29',
        cutoff=t,signal='2019-04-30T16:00:01-04:00',action='2019-05-01T09:30:00-04:00',expires='2019-05-01T16:00:00-04:00')
    attach_fixture(packet,rule)
    def pin(p):
        return dict(purpose='fixture',enabled=True,sha256=digest(canon(p)),rule=rule)
    def check(p):
        return rank(p,rule,pin(p),now,ids)
    r=check(packet)
    top,last=(ids[-1],ids[0]) if direction==1 else (ids[0],ids[-1])
    assert len(r['rows'])==20 and r['rows'][0]['id']==top and '退出' in r['hold'][last] and '续持' in r['hold'][top]
    assert check(packet)==r and not r['current']
    for field,value in [('type','ETF'),('market','XNYS'),('received',now),('qualified',False),('unit','other'),(a,None),('issues',['delisted'])]:
        p=copy.deepcopy(packet)
        p['rows'][ids.index(top)][field]=value
        result=check(p)
        assert not result['rows'] and set(result['hold'].values())=={'待核'}
        assert top in result['rejected'] and result['hold'][top]=='待核' and result['pool']==22
        assert not rank(p,rule,pin(packet),now)['rows']
    assert not rank(packet,rule,pin(packet),packet['expires'])['rows']
    assert not rank(packet,rule,dict(pin(packet),enabled=False),now)['rows']
    assert not check(dict(packet,rows=rows[:-1]))['rows']
    assert not check(dict(packet,returns=1))['rows']
    assert check(dict(packet,rows=[],ids=[]))['status']=='无候选'
    wrong=copy.deepcopy(packet)
    wrong['rows'][0]['ticker']=wrong['rows'][1]['ticker']
    assert check(wrong)['status']=='代码冲突'
    small=dict(packet,ids=ids[:3],rows=rows[:3])
    assert len(check(small)['rows'])==3 and check(small)['hold'][ids[3]]=='待核'
    for row in rows:row[a]=10
    attach_fixture(packet,rule)
    assert [x['id'] for x in check(packet)['rows']]==ids[:20]
    print(rule,'fixture verified')
