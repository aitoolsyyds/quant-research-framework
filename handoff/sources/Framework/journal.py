"""Append-only isolated diagnostic records. The recovery disk is never treated as T7."""
import json,hashlib,os,subprocess,shutil,uuid
from pathlib import Path
from contextlib import contextmanager
import fcntl,read_guard
HERE=Path(__file__).resolve().parent
def check():
    if HERE!=Path('/home/LOCAL_USER/quant-migration/restore/t7/计算结果/Windows-MVP/Framework'):
        raise OSError('workspace')
    volume=subprocess.check_output(['findmnt','-no','UUID,FSTYPE','-T',str(HERE)],text=True).split()
    if volume!=['fefbdbea-37d0-453b-802c-692151099980','ext4'] or shutil.disk_usage(HERE).free<2**30:
        raise OSError('device')
    folder=HERE/'events'
    folder.mkdir(exist_ok=True)
    if folder.resolve()!=folder or folder.stat().st_dev!=HERE.stat().st_dev:
        raise OSError('redirect')
    return folder
@contextmanager
def event_lock(mode):
    fd=os.open(HERE,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        fcntl.flock(fd,mode)
        yield
    finally:os.close(fd)

def save(event):
    folder=check()
    data=json.dumps(event,sort_keys=True,ensure_ascii=False).encode()
    target=folder/(hashlib.sha256(data).hexdigest()+'.json')
    temp=folder/(uuid.uuid4().hex+'.part')
    with event_lock(fcntl.LOCK_EX):
        directory=os.open(folder,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        linked=False
        created=False
        try:
            with temp.open('xb') as out:
                created=True
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            read_guard.verify()
            # The original .part link doubles as a durable pending marker.
            # A killed writer cannot publish until the final marker unlink.
            os.fsync(directory)
            if target.exists() and pending(target):
                if target.read_bytes()!=data:raise OSError('orphan mismatch')
                target.unlink()  # identical uncommitted inode remains under .part
                os.fsync(directory)
            read_guard.verify()
            os.link(temp,target)
            linked=True
            os.fsync(directory)
            if target.read_bytes()!=data:raise OSError('readback')
            read_guard.verify()
            temp.unlink()
            created=False
            os.fsync(directory)
        except BaseException:
            if created and linked:
                created=False  # never clear pending marker if rollback itself fails
                if not os.path.samestat(temp.stat(),target.lstat()):raise OSError('changed target')
                target.unlink()
                created=True
                os.fsync(directory)
            raise
        finally:
            try:
                if created:temp.unlink()
            finally:os.close(directory)

def pending(path):
    stat=path.lstat()
    if stat.st_nlink==1:return False
    for marker in path.parent.glob('*.part'):
        if len(marker.stem)==32 and all(c in '0123456789abcdef' for c in marker.stem):
            if os.path.samestat(stat,marker.lstat()):return True
    raise OSError('unexpected link count')

def history():
    with event_lock(fcntl.LOCK_SH):
        return _history()
def _history():
    results=[]
    for path in check().glob('*.json'):
        if path.is_symlink():raise OSError('link')
        if pending(path):continue
        data=path.read_bytes()
        if hashlib.sha256(data).hexdigest()!=path.stem:raise OSError('digest')
        results.append(json.loads(data))
    return sorted(results,key=lambda x:x['checked'])
