"""Offline source installation and integrity check. No project imports."""
import argparse, hashlib, json, os, stat, sys, warnings
from pathlib import Path, PurePosixPath
ROOT=Path(os.path.abspath(__file__)).parent
INDEX='SHA256SUMS'
def need(ok, why):
    if not ok: raise RuntimeError(why)
def plain(p):
    s=p.lstat()
    need(not (stat.S_ISLNK(s.st_mode) or getattr(s,'st_file_attributes',0)&1024),'link: '+str(p))
    return s
def tree(base):
    for a in (*reversed(base.parents),base): need(stat.S_ISDIR(plain(a).st_mode),'directory')
    found=set()
    def visit(parent):
        for p in parent.iterdir():
            mode=plain(p).st_mode
            if stat.S_ISDIR(mode): visit(p)
            else:
                need(stat.S_ISREG(mode),'special')
                found.add(p.relative_to(base).as_posix())
    visit(base)
    return found
def read(p):
    need(stat.S_ISREG(plain(p).st_mode),'not regular')
    with os.fdopen(os.open(p,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0)|getattr(os,'O_BINARY',0)),'rb') as f:
        return f.read()
def inventory(base):
    found=tree(base)
    raw=read(base/INDEX)
    rows={}
    for line in raw.decode().splitlines():
        key,n=line.split('  ',1)
        need(n and n not in rows and '\\' not in n and not PurePosixPath(n).is_absolute()
             and not {'.','..',''}&set(n.split('/')) and ':' not in n,'invalid manifest path')
        rows[n]=key
    need(set(rows)|{INDEX}==found and INDEX not in rows,'missing or unlisted file')
    need(len({n.casefold() for n in found})==len(found),'case conflict')
    return rows,raw
def run(base,copy=None):
    rows,raw=inventory(base)
    policy=json.loads(read(base/'PAUSED.json'))
    need(policy==dict(business='paused',network=False,scheduler=False,trading=False,auto_install=False),'pause defaults')
    if copy:
        need(not copy.is_relative_to(base) and not base.is_relative_to(copy),'use an independent directory')
        for a in copy.parents:need(stat.S_ISDIR(plain(a).st_mode),'parent must exist')
        copy.mkdir(mode=0o700)
    count=total=0
    for n,digest in rows.items():
        data=read(base/n)
        need(hashlib.sha256(data).hexdigest()==digest,'checksum mismatch: '+n)
        total+=len(data)
        if not copy and n.endswith('.py'):
            try:compile(data,n,'exec',dont_inherit=True)
            except Exception:raise RuntimeError('compile: '+n) from None
            count+=1
        if copy:
            dst=copy/n
            dst.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
            with dst.open('xb') as out:out.write(data)
    if copy:
        with (copy/INDEX).open('xb') as out:out.write(raw)
    print(json.dumps(dict(files=len(rows)+1,bytes=total+len(raw),python_compiled=count,sha256sums=hashlib.sha256(raw).hexdigest(),business='paused',project_imports=0)))
if __name__=='__main__':
    warnings.simplefilter('ignore')
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--install',type=Path,help='copy into a NEW directory under an existing parent, never run code')
    args=ap.parse_args()
    if args.install:
        target=Path(os.path.abspath(args.install))
        run(ROOT,target)
        run(target)
    else:run(ROOT)

