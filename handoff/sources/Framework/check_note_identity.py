"""Temporary private identity keys, no real user records or symbols."""
from pathlib import Path
import tempfile,secrets,json
import check_notes as api,portal,journal,holding_review as review

tag='Ab'+secrets.token_hex(6)
legacy=dict(line='long',id=tag.upper())
ticker=dict(legacy,kind='ticker')
exact=dict(legacy,kind='permanent',id=tag)
upper=dict(exact,id=tag.upper())
other=dict(exact,line='short')
items=[legacy,ticker,exact,upper,other]
with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
    root=Path(tmp)
    event=portal.reader.refresh()
    ref=review.reference(event)
    with api.running(root) as api.port:
        assert api.send('add',0,items=[legacy])['items']==[legacy]
        request=[dict(ticker,id=tag),ticker,exact,upper,other,exact]
        added=api.send('add',1,items=request)
        assert added['changed']==4 and added['items']==items
        api.send('add',2,items=[dict(exact,kind='verified')],status=400)
        api.send('add',2,items=[dict(exact,source='claimed')],status=400)
        api.send('edit',2,old=legacy,new=ticker,status=400)
        saved=api.send('review',2,reference=ref)
        step=saved['history'][-1]
        assert step['items']==items and step['review']['reference']==ref
        assert all(v['state']=='pending' for v in step['review']['states'].values())
        assert not api.send('review',3,reference=ref)['changed']
        api.send('remove',3,old=ticker)
        assert api.send('edit',4,old=legacy,new=ticker)['items']==items[1:]
    with api.running(root) as api.port:
        read=api.send('read')
        assert read['history'][2]==step and read['items']==items[1:]
        assert api.send('remove',5,old=upper)['items']==[ticker,exact,other]
        assert api.send('purge',6,confirm=True)['items']==[]
        assert not api.send('read')['history']
    for source in [journal.history(),portal.public_history()]:
        assert tag.lower() not in json.dumps(source).lower()
print('mixed legacy, same spelling in two namespaces, permanent case, cross-line, collision, edit, review, restart, isolated purge OK')
