"""Small, pinned control files for MONTH61. Raw quote and result tables are excluded."""
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
PROJ=PIPE.parent
NUM=PROJ/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL=PROJ/"中控/新中控接手_2026-12-01"
STATE=PIPE/"runtime/state"
WAVE=NUM/"A_MONTH61后续波次通用运行与03_04准备_v104"
A92=NUM/"A_MONTH61通用富缓存与空历史修复_v92"
A97=NUM/"A_MONTH61余62桶正式排程_v97"
B101=NUM/"B_MONTH61后续60桶通用独立预期准备_v101"
B108=NUM/"B_MONTH61后续60桶通用结果比较准备_v108"
MIB=1<<20


def need(ok,message):
    if not ok:
        raise ValueError(message)


def wire(v):
    return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()+b"\n"


def sha(b):return sha256(b).hexdigest()


def read(path, cap=8*MIB):
    p=Path(path)
    need(p.is_absolute() and p.resolve()==p and p.suffix in {".json",".py",".md"} and
         not any("dependency_windows" in part for part in p.parts),"CONTROL_PATH_SCOPE")
    with p.open("rb") as f:
        b=f.read(cap+1)
    need(len(b)<=cap,"CONTROL_FILE_CAP")
    return {"path":str(p),"bytes":len(b),"sha256":sha(b)},b


def doc(path,pin=None,cap=8*MIB):
    got,b=read(path,cap)
    need(pin is None or pin==got or pin==got["sha256"],"CONTROL_PIN_DRIFT:"+str(path))
    return json.loads(b),got


def bound(pin):
    return doc(pin["path"],pin)[0]


def publish(path,data):
    raw=wire(data)
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        tmp=Path(f.name)
        try:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
            os.link(tmp,path)
        finally:
            tmp.unlink()
    return {"path":str(path),"bytes":len(raw),"sha256":sha(raw)}


def module(name,path,expected,include=None):
    got,b=read(path)
    need(expected==got or expected==got["sha256"],"FROZEN_MODULE_SHA")
    spec=importlib.util.spec_from_file_location(name,path)
    m=importlib.util.module_from_spec(spec)
    sys.modules[name]=m
    if include:
        sys.path.insert(0,str(include))
    try:
        exec(compile(b,str(path),"exec"),m.__dict__)
    finally:
        if include:
            sys.path.remove(str(include))
    return m
