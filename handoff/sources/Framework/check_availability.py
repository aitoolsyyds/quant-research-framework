from unittest.mock import patch
import receipt, portal
from demo import example,RULES
reader=portal.Reader()
ok=reader.refresh()
assert ok['release_state']=='diagnostic'
assert all(x['candidate_count'] is None and x['eligible_pool'] is None and x['selection']=='unavailable' for x in ok['availability'].values())
for state in ('missing','expired','invalid','withdrawn','unreviewed','changed','incomplete'):
    with patch.object(receipt,'read',return_value=receipt.blocked(state)):
        result=reader.refresh()
    for line,info in result['availability'].items():
        assert info['release_state']==state and info['candidate_count'] is None and info['active_signal'] is None
        assert info['historical_observed'] is None and info['hold']=='pending'
        assert info['history_only']['checked']==ok['checked']
    assert not result['candidates']
assert set(reader.refresh()['release_changes'].values())=={'restored'}
print('7 blocked states x 2 lines, last diagnostic retained, count unknown, restored')
for name in RULES:
    for mode,expected,count in [('normal','ranked',20),('missing','incomplete',None),('late','late',None),
            ('ineligible','ineligible',0),('empty','empty',0),('expired','expired',None),
            ('withdraw','withdrawn',None),('changed','changed',None)]:
        result=example(name,mode)
        data=result['availability']
        assert data['selection']==expected and data['candidate_count']==count
        if mode!='normal':
            assert not result['rows'] and all(x=='待核' for x in result['hold'].values())
        assert not result['current']
print('32/32 count semantics and hold outcomes')
