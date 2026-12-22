"""Local correlation only. Never replay a stored response."""
import os,re
import journal,versions

def directory(key):
    if not re.fullmatch('[a-f0-9]{32}',key):raise ValueError('request')
    root=journal.check()
    path=root/('request-'+key)
    if path.resolve()!=path or (path.exists() and path.stat().st_dev!=root.stat().st_dev):
        raise OSError('redirect')
    return path

def sync(path):
    fd=os.open(path,os.O_DIRECTORY|os.O_NOFOLLOW|os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)

class Manual:
    def __init__(self,reader,key,entry,origin):
        self.reader,self.key=reader,key
        self.entry,self.origin=entry,origin
    def refresh(self):
        if self.origin is not None and (self.entry!='desk' or self.origin==self.key or
            not re.fullmatch('[a-f0-9]{32}',self.origin)):raise ValueError('invalid reference')
        path=directory(self.key)
        path.mkdir(mode=0o700)
        sync(path.parent)
        try:
            return self.reader.refresh(request_id=self.key,entry=self.entry,origin=self.origin)
        except Exception:
            (path/'failed').touch(exist_ok=False)
            sync(path)
            raise OSError('manual refresh failed') from None

def record_task(key,task):
    path=directory(key)
    (path/task).touch(exist_ok=False)
    sync(path)

def lookup(key):
    path=directory(key)
    matches=[e for e in journal.history() if e.get('request_id')==key]
    result=dict(request_id=key,state='unknown',task=None)
    if not path.exists() and not matches:return result
    files=list(path.iterdir())
    if any(x.is_symlink() or not x.is_file() or x.stat().st_size or
           not re.fullmatch('failed|[a-f0-9]{64}',x.name) for x in files):raise ValueError('marker')
    tasks=[x.name for x in files if x.name!='failed']
    if len(tasks)>1 or len(matches)>1:raise ValueError('conflict')
    result.update(task=next(iter(tasks),None),state='failed' if path/'failed' in files else 'pending')
    if matches:
        event=matches[0]
        if (event['trigger']!='manual' or event['task']!=result['task'] or
            versions.verify(event,versions.area())!='verified'):raise ValueError('receipt')
        result.update(state='recorded',checked=event['checked'],status=event['status'])
    return result
