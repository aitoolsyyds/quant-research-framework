"""Fault injection is confined to a unique diagnostic test key. No publisher files changed."""
from unittest.mock import patch
import uuid
import receipt as r, isolated_update as timer, journal, portal
slot='test-'+uuid.uuid4().hex+'-1'
def tick():
    result=timer.receive(slot)
    assert result['current']=='unavailable' and not result['candidates'] and result['hold']=='pending'
    return result
orig=r.raw_file
def revoke(root,path,*args):
    if path=='Data/current.json': return b'{"status":"withdrawn"}'
    return orig(root,path,*args)
a=tick()
assert a['release_state']=='diagnostic' and not a['reused']
assert tick()['reused']
with patch.object(r,'raw_file',revoke):
    b=tick()
    assert not b['reused'] and b['release_state']=='withdrawn' and not b['incoming']['lines']
    assert b['release_changes']==dict(long='isolated',short='isolated')
    assert b['last_diagnostic']['long']['checked']==a['checked']
c=tick()
assert not c['reused'] and c['release_changes']==dict(long='restored',short='restored')
assert tick()['reused'] and c['task']==a['task']
def lose(root,path,*args):
    if path.endswith('/short.json'):raise FileNotFoundError()
    return orig(root,path,*args)
with patch.object(r,'raw_file',lose):
    d=tick()
    assert not d['reused'] and d['release_state']=='partial' and list(d['incoming']['lines'])==['long']
    assert d['last_diagnostic']['short']['checked']==c['checked']
e=tick()
assert e['release_changes']==dict(short='restored',long='unchanged')
def broken(line):
    if line=='long':raise OSError()
    return portal.diagnostic(line)
f=timer.receive(slot,broken)
assert not f['reused'] and f['status']=='partial' and f['release_state']=='diagnostic'
assert not tick()['reused']
history=[ev for ev in journal.history() if ev.get('slot')==slot]
assert len(history)==7
print(slot,[(ev['status'],ev['release_state']) for ev in history])
