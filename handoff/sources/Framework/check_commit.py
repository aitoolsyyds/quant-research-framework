"""Change an isolated stand-in dependency at commit boundaries, never a frozen source."""
from pathlib import Path
from tempfile import TemporaryDirectory
import threading,time,os
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
import journal,read_guard,receipt,portal
with TemporaryDirectory(dir=Path.cwd()) as tmp:
    root=Path(tmp)
    source=root/'rights'
    source.write_bytes(b'yes')
    real_link=os.link
    for phase in ['pre','post','existing','success']:
        source.write_bytes(b'yes')
        event=dict(checked='2019-01-01',task='isolated')
        if phase=='existing':
            with patch.object(journal,'check',return_value=root):journal.save(event)
        def link(a,b):
            real_link(a,b)
            if phase=='post':
                source.write_bytes(b'no!')
                os.utime(source,ns=(stamp,stamp))
                start.set()
                assert waiting.wait(3)
                assert not done.is_set()
        def observer():
            assert start.wait(3)
            waiting.set()
            result=journal.history()
            done.set()
            return result
        start,waiting,done=threading.Event(),threading.Event(),threading.Event()
        with patch.object(journal,'check',return_value=root),patch.object(os,'link',link),ThreadPoolExecutor(1) as pool:
            if phase=='post':future=pool.submit(observer)
            with read_guard.capture():
                assert receipt.raw_file(root,'rights')==b'yes'
                stamp=source.stat().st_mtime_ns
                if phase=='pre':source.write_bytes(b'no!')
                if phase=='success':event['task']='second'
                try:journal.save(event)
                except OSError:assert phase!='success'
                else:assert phase=='success'
            if phase=='post':assert future.result()==[]
            assert len(journal.history())=={'pre':0,'post':0,'existing':1,'success':2}[phase]
            assert not list(root.glob('*.part'))
    # Real reader, isolated journal and a dependency added to its read set.
    source.write_bytes(b'yes')
    def load(line):
        receipt.raw_file(root,'rights')
        return portal.diagnostic(line)
    reader=portal.Reader(load)
    reader.persist=True
    def change(a,b):
        real_link(a,b)
        if b.parent==root:source.write_bytes(b'no!')
    with patch.object(journal,'check',return_value=root),patch.object(os,'link',change):
        try:reader.refresh('commit_test')
        except OSError:pass
        else:raise AssertionError('unexpected publish')
        assert not reader.history and not reader.last and len(journal.history())==2
print('pre/post drift including preserved mtime, concurrent read isolation, prior record retained, rollback and reader state verified')
