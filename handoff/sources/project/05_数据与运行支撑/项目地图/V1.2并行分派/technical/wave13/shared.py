"""Wave 13 exact paths, immutable input pins and sandbox inspection."""
from hashlib import sha256,file_digest
import json
import os
from pathlib import Path
from types import SimpleNamespace
import sys

HERE=Path(__file__).resolve().parent
TECH=HERE.parent
ROOT=HERE.parents[4]
V3=TECH/"wave9/std5_full_year_candidate_v3"
W11=TECH/"wave11"
W12=TECH/"wave12"
PY=ROOT/".venv-qlib/bin/python"
SOURCE=V3/"outputs/native_year/192707/source_frame"
ORIGINAL=SOURCE.parent
OFFSETS=(248,244,240)
ID=192707
MAX_RSS=1<<30
SECONDS=120


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode()


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as f:
        return dict(path=str(path),bytes=os.fstat(f.fileno()).st_size,sha256=file_digest(f,"sha256").hexdigest())


def match(ref,path=None):
    p=Path(ref["path"])
    need((path is None or p==path) and p.resolve(strict=True)==p and pin(p)==ref,"EXACT_PIN "+str(p))
    return p


def write(path,value):
    with path.open("xb") as f:
        f.write(wire(value)+b"\n")
    return pin(path)


def setup():
    sys.path[:0]=[str(W12),str(W11)]
    import trajectory_cache
    import support
    import run
    return run,support,trajectory_cache


def audit(calendar):
    permitted={SOURCE/"window.parquet",Path(calendar),W12/"cache/payload.json.gz"}
    accesses=[]
    def guard(event,args):
        need(event!="fcntl.flock","NO_PRODUCTION_LOCK")
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).resolve()
        if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need(p.is_relative_to(HERE),"WRITE_OUTSIDE_WAVE13 "+str(p))
        if p.is_relative_to(ROOT) and p.suffix in {".parquet",".npz",".npy",".gz",".zip",".zst"}:
            need(p in permitted or p.is_relative_to(HERE),"UNAPPROVED_PRICE_BODY "+str(p))
            if not p.is_relative_to(HERE):
                accesses.append(str(p))
    sys.addaudithook(guard)
    return accesses


def private_pins(out):
    return {str(f.relative_to(out)):pin(f) for f in sorted(out.rglob("*")) if f.is_file()}
