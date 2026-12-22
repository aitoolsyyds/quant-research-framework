"""Cross-read the diagnostic recovery report against the immutable event journal."""
from pathlib import Path
import hashlib,json,sys,journal,versions

def verify(key):
    assert len(key)==64 and all(c in '0123456789abcdef' for c in key)
    raw=Path('01-recovery-'+key[:16]+'.json').read_bytes()
    assert hashlib.sha256(raw).hexdigest()==key
    value=json.loads(raw)
    assert value['scheduled'] is value['signal'] is False and value['external_calls']==0
    assert set(value['events'])=={'long','short'}
    events=journal.history()
    store=versions.area()
    slots=set()
    for line,expected in [('short',['verified','partial','verified']),('long',['verified'])]:
        refs=value['events'][line]
        slot=refs[0]['slot']
        assert slot not in slots
        slots.add(slot)
        rows=[e for e in events if e.get('slot')==slot]
        assert len(rows)==len(refs) and [e['status'] for e in rows]==expected
        for item,event in zip(refs,rows):
            assert event['trigger']=='isolated_timer' and versions.verify(event,store)=='verified'
            assert item==dict(time=event['checked'],slot=slot,state=event['status'],task=event['task'],version=event['version_key'])
            assert event['release_state']=='diagnostic'
            assert event['lines']['long']['ok'] and event['lines']['short']['ok']==(event['status']=='verified')
            assert all(v['selection']=='unavailable' and v['hold']=='pending' for v in event['availability'].values())
        assert refs[0]['version']==refs[-1]['version']
        if line=='short':assert refs[0]['version']!=refs[1]['version']
    print(key[:16],'independent readback 4/4, 2 slots, partial isolated to short, prior version restored')
for pin in sys.argv[1:]:verify(pin)
