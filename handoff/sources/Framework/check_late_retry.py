"""Old requests may be traced, never republished over a later slot."""
import uuid
from unittest.mock import patch
import portal,journal,isolated_update,versions
key='test-'+uuid.uuid4().hex+'-'
a,b=[isolated_update.receive(key+str(i)) for i in (1,2)]
assert a['status']==b['status']=='verified'
retry=isolated_update.receive(key+'1')
events=[e for e in journal.history() if (e.get('slot') or '').startswith(key)]
print('slots after delayed retry',[e['slot'][-1] for e in events])
errors=[]
if len(events)!=2 or not retry.get('superseded') or retry.get('checked')!=a['checked']:errors.append('stale republish')
with patch.object(journal,'history',return_value=[dict(events[0],trigger='manual',version_key='0'*64)]):
    recovered=portal.Reader(persist=True)
    if recovered.last or recovered.history or recovered.contacts:errors.append('invalid restored')
assert not errors,errors
assert retry['reused'] and retry['current']=='unavailable' and retry['hold']=='pending' and not retry['candidates']
assert retry['task']==a['task'] and retry['superseded_by']==b['task']
assert 'incoming' not in retry and 'lines' not in retry
assert isolated_update.receive(key+'2')['reused']
with patch.object(versions,'verify',return_value='invalid'):
    try:isolated_update.receive(key+'1')
    except OSError:pass
    else:raise AssertionError('damaged earlier slot')
print('stale requests historical only; newer result and intact history retained')
