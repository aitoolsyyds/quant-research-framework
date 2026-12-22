"""Exercise HTTP, real on-disk diagnostic event versions and a disposable note store."""
from pathlib import Path
import tempfile,json,secrets
from unittest.mock import patch
import check_notes as test, portal,holding_review as review,journal,versions
def snap():
    data=portal.reader.refresh()
    return review.reference(data)
with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
    root=Path(tmp)
    first=snap()
    a=dict(line='long',id='NOTE-'+secrets.token_hex(8).upper())
    b=dict(a,line='short')
    with test.running(root) as test.port:
        test.send('review',0,reference=first,status=400)
        test.send('add',0,items=[a,b])
        test.send('review',1,reference=dict(first,task='stale'),status=412)
        test.send('review',1,reference=dict(first,action='exit'),status=400)
        result=test.send('review',1,reference=first)
        assert result['revision']==2 and result['changed']==2
        step=result['history'][-1]
        assert step['review']['reference']==first and step['items']==[a,b]
        assert all(row['state']=='pending' for row in step['review']['states'].values())
        assert test.send('review',2,reference=first)['changed']==0
        second=snap()
        assert first['task']==second['task'] and first['checked']!=second['checked']
        test.send('review',2,reference=first,status=412)
        with patch.object(versions,'verify',return_value='invalid'):
            test.send('review',2,reference=second,status=412)
        latest=review.latest
        calls=[]
        def interrupt(*args):
            if calls:raise review.Stale()
            calls.append(True)
            return latest(*args)
        with patch.object(review,'latest',interrupt):
            test.send('review',2,reference=second,status=412)
        assert test.send('read')['history']==result['history']
        test.send('remove',2,old=a)
        test.send('review',2,reference=second,status=409)
        assert test.send('review',3,reference=second)['changed']==1
        assert not test.send('read',token=secrets.token_hex(32))['history']
    with test.running(root) as test.port:
        saved=test.send('read')
        assert saved['revision']==4 and saved['items']==[b]
        prior,current=saved['history'][1::2]
        assert prior==step and current['items']==[b] and current['review']['reference']==second
        assert a['id'] not in json.dumps(journal.history()) and a['id'] not in json.dumps(portal.public_history())
        assert test.send('purge',4,confirm=True)['history']==[]
print('two manual events, exact pairing, duplicate, stale, damaged, mid-commit, restart, per-owner, no shared note data, cleanup passed',first['task'])
