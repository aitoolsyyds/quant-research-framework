"""One explicitly injected test slot per call. Never creates a scheduler."""
import fcntl, os, re
import portal, journal,versions

def receive(slot,loader=portal.diagnostic):
    if not re.fullmatch(r'test-[0-9a-f]{32}-[12]',slot):
        raise ValueError('仅接受隔离测试时点')
    fd=os.open(journal.check(),os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX)
        events=[e for e in journal.history() if e['trigger']=='isolated_timer' and
                (e.get('slot') or '')[:-1]==slot[:-1]]
        # A later due slot may already have finished, even if its reply was lost.
        # Never turn a delayed retry into a newly published decision.
        folder=versions.area()
        newer=[e for e in events if e['slot']>slot]
        if newer:
            original=next((e for e in reversed(events) if e['slot']==slot),None)
            if any(versions.verify(e,folder)!='verified' for e in (original,newer[-1]) if e):
                raise OSError('historical version unavailable')
            return dict(slot=slot,status='superseded',superseded=True,superseded_by=newer[-1]['task'],
                        task=original['task'] if original else None,checked=original['checked'] if original else None,
                        reused=original is not None,current='unavailable',hold='pending',candidates=[])
        reader=portal.Reader(loader)
        reader.persist=True
        for event in events:
            if versions.verify(event,folder)!='verified':continue
            reader.previous=event.get("incoming",{})
            reader.contacts=portal.last_contact(reader.contacts,event)
            for line,v in event['lines'].items():
                if v['ok']:
                    reader.last[line]=v['last']
                    reader.history[v['archive']['version']]=v['archive']
        result=reader.refresh('isolated_timer',slot,prior=events[-1] if events else None)
        result.setdefault('reused',False)
        return result
    finally:
        os.close(fd)
