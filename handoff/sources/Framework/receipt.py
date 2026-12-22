"""Read-only 02 handoff. A verified envelope alone grants no stock display rights."""
import revision,read_guard
import fcntl, hashlib, json, os, re, stat
from pathlib import Path
from contextlib import contextmanager
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[1]
def sha(data):
    return hashlib.sha256(data).hexdigest()

def unique(pairs):
    if len(dict(pairs))!=len(pairs):
        raise ValueError('重复键')
    return dict(pairs)

def parse(raw):
    def reject(token):
        raise ValueError('非法数值')
    return json.loads(raw.decode('utf-8-sig'),object_pairs_hook=unique,parse_constant=reject)

def raw_file(root,relative,limit=4*1024*1024):
    path=root/relative
    if path.resolve()!=path or not path.is_relative_to(root):
        raise ValueError('路径不符')
    with path.open('rb') as f:
        a=os.fstat(f.fileno())
        read_guard.mark(path,a)
        if not stat.S_ISREG(a.st_mode) or a.st_dev!=root.stat().st_dev or a.st_size>limit:
            raise ValueError('设备或文件不符')
        raw=f.read(limit+1)
        b=path.stat()
        if len(raw)!=a.st_size or (a.st_dev,a.st_ino,a.st_size,a.st_mtime_ns)!=(b.st_dev,b.st_ino,b.st_size,b.st_mtime_ns):
            raise ValueError('读取中变更')
        return raw

def blocked(state):
    return dict(state=state,current=False,lines={})

def inspect_release(root,review,now):
    try:
        pointer=raw_file(root,'Data/current.json',65536)
    except FileNotFoundError:
        return blocked('missing')
    info=parse(pointer)
    if type(info)!=dict:raise ValueError('入口')
    if info.get('withdrawn_at') or info.get('withdrawn') or info.get('revoked') or info.get('status') in ('withdrawn','revoked'):
        return blocked('withdrawn')
    batch=info['batch_id']
    if not isinstance(batch,str) or not re.fullmatch(r'[\w-][\w.-]{0,180}',batch):
        raise ValueError('批号')
    if info['manifest']!=f'releases/{batch}/manifest.json':
        raise ValueError('清单路径')
    rel='Data/'+info['manifest']
    raw=raw_file(root,rel)
    pin=sha(raw)
    if info['sha256']!=pin:raise ValueError('清单摘要')
    manifest=parse(raw)
    if manifest['batch_id']!=batch:raise ValueError('批次错配')
    for x in (info,manifest):
        if x.get('withdrawn_at') or x.get('revoked') or x.get('withdrawn') or x.get('status') in ('withdrawn','revoked'):
            return blocked('withdrawn')
        if x.get('expires_at') is not None:
            expires=datetime.fromisoformat(x['expires_at'])
            if expires.utcoffset() is None:raise ValueError('缺时区')
            if now>=expires:return blocked('expired')
    report=review(root,info,manifest)
    if raw_file(root,rel)!=raw or raw_file(root,'Data/current.json',65536)!=pointer:
        return blocked('changed')
    return dict(report,batch_id=batch,sha256=pin,entry_sha256=sha(pointer),current=False)

def pending(root,info,manifest):
    return blocked('unreviewed')

def read(root=ROOT,review=pending):
    try:
        return inspect_release(root,review,datetime.now(timezone.utc))
    except (ValueError,KeyError,TypeError,AttributeError,OverflowError,IndexError,RecursionError):
        return blocked('invalid')
    except OSError:
        return blocked('incomplete')

@contextmanager
def shared(root=ROOT):
    fd=os.open(root,os.O_DIRECTORY|os.O_RDONLY|os.O_NOFOLLOW)
    try:
        fcntl.flock(fd,fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)

ACCEPTED={'dev02-686c718f28a576f159f7393d':'151124007e997ba3993be51ab8f1637c0f119161e8e4aeca3d2aeaafb6e6ba3f'}

def verified(root,info,manifest):
    """Replay independently accepted diagnostic scope, never a permission to rank."""
    batch=info['batch_id']
    if batch not in ACCEPTED:
        result=pending(root,info,manifest)
        old=manifest.get('supersedes')
        if isinstance(old,str) and old in ACCEPTED:
            original=raw_file(root,'Framework/accepted-'+old+'.json')
            if sha(original)!=ACCEPTED[old]:raise ValueError('原版回执已变化')
            prev=parse(original)
            baseline=raw_file(root,'Data/releases/'+old+'/manifest.json')
            if sha(baseline)!=prev['sha256']:raise ValueError('原版清单已变化')
            result.update(supersedes=old,review_required=revision.changes(parse(baseline),manifest))
        return result
    proof=raw_file(root,'Framework/accepted-'+batch+'.json')
    if sha(proof)!=ACCEPTED[batch]:raise ValueError('接收依据改变')
    review=parse(proof)
    if (review['sha256']!=info['sha256'] or review['batch_id']!=batch or
        info['status']!='diagnostic_only' or manifest['withdrawn_at'] is not None or
        sha(raw_file(root,'Framework/audit02.py'))!=review['auditor']):
        raise ValueError('版本或用途不符')
    if sha(raw_file(root,'Data/current.json'))!=review['entry_sha256']:
        raise ValueError('入口变化')
    sources=review['sources']
    if sources!=manifest['sources'] or review['files']!=manifest['files']:raise ValueError('依赖漂移')
    affected=set()
    for ref,pin in sources.items():
        kind,name=ref.split('/',1)
        parent={'project':root.parents[2]/'project','results':root.parent}[kind]
        try:
            path=parent/name
            if path.resolve()!=path or not path.is_relative_to(parent):raise ValueError('来源路径异常')
            with path.open('rb') as file:
                read_guard.mark(path,os.fstat(file.fileno()))
                if hashlib.file_digest(file,'sha256').hexdigest()!=pin:raise ValueError('来源改变')
        except (OSError,ValueError):
            if name.endswith('/月末诊断.parquet'):affected.add('long')
            elif name.endswith('/每日诊断.parquet'):affected.add('short')
            else:raise
    for name,pin in review['files'].items():
        try:
            raw=raw_file(root,'Data/releases/'+batch+'/'+name)
            if sha(raw)!=pin:raise ValueError('包内文件改动')
        except (OSError,ValueError):
            if name in ('long.json','short.json'):affected.add(name[:-5])
            else:raise
    lines={k:v for k,v in review['lines'].items() if k not in affected}
    line_keys={line:revision.line_key(manifest,line) for line in lines}
    return dict(supersedes=manifest.get('supersedes'),line_keys=line_keys,state='diagnostic' if not affected else 'partial' if lines else 'invalid',lines=lines,
                affected=sorted(affected),quality=review['quality'],published_at=review['published_at'],
                review_sha256=ACCEPTED[batch],source_count=len(sources),allowed_uses=review['allowed_uses'])
