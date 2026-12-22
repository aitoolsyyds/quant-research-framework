"""Per-request read set. Check identities immediately before and after linking an event."""
from contextlib import contextmanager
from contextvars import ContextVar

active=ContextVar('read_set',default=None)
permissions=ContextVar('permission_checks',default=None)

def retain(check):
    # The registry and current clock can change even when all file stats match.
    checks=permissions.get()
    if checks is not None:checks.append(check)

def mark(path,st):
    seen=active.get()
    if seen is not None:
        value=(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
        if seen.setdefault(path,value)!=value:raise OSError('同次读取的来源发生变化')
def verify():
    seen=active.get()
    if seen is not None:
        for path in seen:
            if path.resolve()!=path:raise OSError('来源路径改变')
            mark(path,path.stat())
    for check in permissions.get() or ():
        if not check():raise OSError('本次核对用途已撤回或到期')
@contextmanager
def capture():
    token=active.set({})
    guard=permissions.set([])
    try:yield
    finally:
        permissions.reset(guard)
        active.reset(token)
