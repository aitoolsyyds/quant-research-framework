import json, fcntl, os
from pathlib import Path
from tempfile import TemporaryDirectory
import receipt
from journal import check
check()
with TemporaryDirectory(dir=Path.cwd()) as folder:
    root=Path(folder)
    current=root/'Data/current.json'
    batch=root/'Data/releases/test/manifest.json'
    batch.parent.mkdir(parents=True)
    def put(path,**fields):
        path.write_text(json.dumps(fields))
        return receipt.sha(path.read_bytes())
    def load(**fields):
        digest=put(batch,batch_id='test',**fields)
        put(current,batch_id='test',manifest='releases/test/manifest.json',sha256=digest)
    def state(result):
        assert not result['current'] and not result['lines']
        return result['state']
    with receipt.shared(root):
        fd=os.open(root,os.O_DIRECTORY)
        try:
            try:fcntl.flock(fd,fcntl.LOCK_NB|fcntl.LOCK_EX)
            except BlockingIOError:pass
            else:raise AssertionError('exclusive lock unexpectedly succeeded')
        finally:os.close(fd)
        assert state(receipt.read(root))=='missing'
        load()
        assert state(receipt.read(root))=='unreviewed'
        load(expires_at='2019-02-01T13:00:00Z')
        assert state(receipt.read(root))=='expired'
        load(withdrawn=True)
        assert state(receipt.read(root))=='withdrawn'
        load()
        put(batch,batch_id='test',changed=True)
        assert state(receipt.read(root))=='invalid'
        load()
        def change(root,info,m):
            put(current,status='withdrawn')
            return {'state':'diagnostic','lines':{'long':{}}}
        assert state(receipt.read(root,change))=='changed'
        assert state(receipt.read(root))=='withdrawn'
        current.write_text('{"batch_id":"test","batch_id":"test"}')
        assert state(receipt.read(root))=='invalid'
        load()
        obj=json.loads(current.read_text())
        for key,value in [('batch_id','../test'),('manifest','../releases/test/manifest.json'),('sha256','0'*64)]:
            put(current,**dict(obj,**{key:value}))
            assert state(receipt.read(root))=='invalid'
        batch.unlink()
        put(current,**obj)
        assert state(receipt.read(root))=='incomplete'
print('02 read boundary: shared/exclusive lock, absence, pending, expiry, withdrawal, tampering, mid-read change, duplicate keys, traversal, missing file verified')
