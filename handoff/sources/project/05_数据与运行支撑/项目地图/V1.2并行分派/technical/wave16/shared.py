"""Immutable PRICE265 input and native phase boundaries for Wave14."""
from hashlib import file_digest,sha256
import json
import os
from pathlib import Path
import shutil
import sys

SCRIPTS=Path(__file__).resolve().parent
HERE=Path(os.environ["WAVE16_PAIR_DIR"]).resolve()
if HERE.parent!=SCRIPTS or HERE.name not in {"pair_02","pair_03","pair_04","pair_05"}:
    raise ValueError("EXACT_WAVE16_PRIVATE_PAIR_DIRECTORY")
TECH=SCRIPTS.parent
ROOT=TECH.parents[3]
V3=TECH/"wave9/std5_full_year_candidate_v3"
W11=TECH/"wave11"
W12=TECH/"wave12"
W13=TECH/"wave13"
PY=ROOT/".venv-qlib/bin/python"
ORIGINAL=V3/"outputs/native_year"
ID=192707
NATIVE=ORIGINAL/str(ID)
SOURCE=NATIVE/"source_frame"
OFFSETS=tuple(range(248,-1,-4))
PREFIX=48
NEXT=12
MAX_RSS=1<<30
WALL_LIMIT=600


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode()


def sha(data):
    return sha256(data).hexdigest()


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


def copied(source,dest):
    with source.open("rb") as it,dest.open("xb") as out:
        shutil.copyfileobj(it,out)


def tree_pins(out):
    return {str(f.relative_to(out)):pin(f) for f in sorted(out.rglob("*")) if f.is_file()}


def deps():
    sys.path[:0]=[str(W12),str(W11)]
    import support
    import trajectory_cache
    import run
    return run,support,trajectory_cache


def audit(calendar, *, extra_body=(), private_lock=None):
    permitted={SOURCE/"window.parquet",Path(calendar),*extra_body}
    opened=[]
    def guard(event,args):
        if event=="fcntl.flock":
            need(private_lock is not None,"NO_SHARED_OR_UNRELATED_LOCK")
            a=os.fstat(args[0])
            allowed=[p.stat() for p in private_lock if p.is_file()]
            need(any((a.st_dev,a.st_ino)==(x.st_dev,x.st_ino) for x in allowed),"NO_SHARED_OR_UNRELATED_LOCK")
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).resolve()
        if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need(p.is_relative_to(HERE),"WRITE_OUTSIDE_WAVE14 "+str(p))
        if p.is_relative_to(ROOT) and p.suffix in {".parquet",".npz",".npy",".gz",".zip",".zst"}:
            need(p in permitted or p.is_relative_to(HERE),"UNAPPROVED_SOURCE_BODY "+str(p))
            if not p.is_relative_to(HERE):
                opened.append(str(p))
    sys.addaudithook(guard)
    return opened


def input_docs():
    request=read(V3/"REQUEST.json")
    release=read(match(request["release"],V3/"RELEASE.json"))
    root=read(ORIGINAL/"READY.json")
    native=read(match(root["natives"][0],NATIVE/"READY.json"))
    need(root["keys"]==native["keys"]==79632 and len(native["blocks"])==63,"EXACT_ACCEPTED_NATIVE_YEAR")
    actual=read(V3/"RESULT.json")["sha256_refs"]["request"]
    match(actual,V3/"REQUEST.json")
    return request,release,root,native


def clone_prefix(out,n,root,native):
    f=out/str(ID)
    frame=f/"source_frame"
    frame.mkdir(parents=True)
    for name in ("BOUNDARY.json","window_manifest.json","window.parquet"):
        copied(SOURCE/name,frame/name)
    need(pin(frame/"window.parquet")["sha256"]==pin(SOURCE/"window.parquet")["sha256"],"APPROVED_NATIVE_FRAME")
    copied(ORIGINAL/"SCOPE.json",out/"SCOPE.json")
    window=f/"coordinate_window.parquet"
    orig=NATIVE/"coordinate_window.parquet"
    copied(orig,window)
    rebound=pin(window)
    for off,ref in zip(OFFSETS[:n],native["blocks"][:n],strict=True):
        before=match(ref,NATIVE/f"block_{off:03}"/"COMMIT.json")
        cm=read(before)
        need(cm["binding"]==root["binding"] and cm["window"]["sha256"]==rebound["sha256"],"ORIGINAL_COMMIT_COORDINATES")
        block=f/f"block_{off:03}"
        block.mkdir()
        refs={}
        for name,table in cm["tables"].items():
            previous=match(table,before.parent/(name+".parquet"))
            dest=block/previous.name
            copied(previous,dest)
            refs[name]=pin(dest)
            need(refs[name]["sha256"]==table["sha256"],"PREFIX_CLONE_TABLE_SHA")
        write(block/"COMMIT.json",cm|dict(tables=refs,window=rebound))


def compare_block(output,off,native):
    index=OFFSETS.index(off)
    old_ref=native["blocks"][index]
    old=read(match(old_ref,NATIVE/f"block_{off:03}"/"COMMIT.json"))
    file=output/str(ID)/f"block_{off:03}"/"COMMIT.json"
    new=read(file)
    fields=("native","dates","keys","binding","canonical","states")
    need(all(old[k]==new[k] for k in fields) and len(old["tables"])==len(new["tables"])==7,"ORIGINAL_BLOCK_CONTRACT")
    values={}
    for name,ref in new["tables"].items():
        match(ref,file.parent/(name+".parquet"))
        need(ref["sha256"]==old["tables"][name]["sha256"] and ref["bytes"]==old["tables"][name]["bytes"],
             "EXACT_FIRST_PARTY_PARQUET "+name)
        values[name]=ref["sha256"]
    return dict(offset=off,keys=new["keys"],dates=new["dates"],states=new["states"],row_sha=new["canonical"],
                current=pin(file),accepted_reference=old_ref,table_sha_values=values)
