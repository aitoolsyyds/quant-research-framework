from unittest.mock import patch
import portal,demo,rules
for rule,(a,b,*rest) in rules.RULES.items():
    with patch.object(demo,'rank',wraps=rules.rank) as spy:
        demo.example(rule,'normal')
        p,_,pin,now,held=spy.call_args.args
    for row in p['rows']:
        row[a]=row[b]
    demo.attach_fixture(p,rule)
    def run(at=now,enabled=True):
        return rules.rank(p,rule,dict(pin,sha256=rules.digest(rules.canon(p)),enabled=enabled),at,iter(held+['outside']))
    x=run()
    assert x['hold']['outside']=='待核' and x['hold_evidence']['outside']['rank'] is None
    for rank,sid in enumerate(held,1):
        detail=x['hold_evidence'][sid]
        assert detail['rank']==rank and detail['tied_at_limit'] and detail['expires']==p['expires']
        assert x['hold'][sid].startswith('续持' if rank<=20 else '退出')
    for failed in [run(p['expires']),run(enabled=False),run(p['cutoff'])]:
        assert not failed.get('hold_evidence') and set(failed['hold'].values())=={'待核'}
    # Change only a scored input and its matching source field, leaving count and owner fixed.
    row=p['rows'][-1]
    row[a]=row[b]*(0.5 if rule=='roc10_reversal' else 2)
    demo.attach_fixture(p,rule)
    y=run()
    assert y['version']!=x['version'] and y['hold_evidence'][held[-1]]['rank']==1
    assert y['hold'][held[-1]].startswith('续持') and y['hold'][held[19]].startswith('退出')
    row['version']='different'
    assert set(run()['hold'].values())=={'待核'}
    print(rule,'tie boundary, unknown id, downgrade, replacement with equal count, precise reasons verified')
