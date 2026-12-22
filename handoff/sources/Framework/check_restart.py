"""Restart and concurrent retry against read-only C archives. No recurring process."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json,sys,subprocess,uuid,threading
from unittest.mock import patch
import portal,journal,isolated_update
if __name__=='__main__' and len(sys.argv)==3:
    slot,fault=sys.argv[1:]
    def load(line):
        if fault=='missing' or (fault=='partial' and line=='short'):
            raise OSError('test')
        return portal.diagnostic(line)
    print(json.dumps(isolated_update.receive(slot,load)))
elif __name__=='__main__':
    key='test-'+uuid.uuid4().hex+'-'
    def run(n,fault='ok'):
        return json.loads(subprocess.check_output([sys.executable,'-B',__file__,key+str(n),fault]))
    # One short-lived timer to exercise automatic invocation, with no recurring service.
    output=[]
    timer=threading.Timer(0.05,lambda:output.append(run(1)))
    timer.start()
    timer.join(10)
    assert not timer.is_alive() and len(output)==1
    a=output[0]
    assert a['status']=='verified' and run(1)['reused']
    b=run(2,'missing')
    assert b['status']=='failed' and b['lines']['long']['last']['checked']==a['checked']
    c=run(2,'partial')
    assert c['status']=='partial' and c['lines']['short']['last']['checked']==a['checked']
    with ThreadPoolExecutor(max_workers=2) as pool:
        d,e=list(pool.map(run,[2,2]))
    assert d['reused']!=e['reused'] and d['task']==e['task']==b['task']==c['task']
    assert d['checked']==e['checked'] and d['versions']==e['versions']==a['versions']
    events=[ev for ev in journal.history() if (ev.get('slot') or '').startswith(key)]
    assert [ev['status'] for ev in events]==['verified','failed','partial','verified']
    reader=portal.Reader()
    reader.persist=True
    with patch.object(journal,'save',side_effect=OSError('write lost')):
        try:reader.refresh()
        except OSError:pass
        else:raise AssertionError('lost write')
    assert not reader.history and not reader.last
    print(key,'cross-process history',[(ev['status'],ev['task'][:12]) for ev in events],
          'concurrent retry published once, write failure retained no new state')
