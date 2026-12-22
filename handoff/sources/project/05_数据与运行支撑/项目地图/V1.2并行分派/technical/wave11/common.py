"""Read scope and immutable references for one bounded PRICE265 experiment."""
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
TECH=HERE.parent
ROOT=HERE.parents[4]
V3=TECH/"wave9/std5_full_year_candidate_v3"
NATIVE=192707
FROZEN_OUT=V3/"outputs/native_year"
SOURCE=FROZEN_OUT/str(NATIVE)/"source_frame"
PIPE=ROOT/"因子研究与量化选股/本地自动流水线_2026-12-03"
PY=ROOT/".venv-qlib/bin/python"
ORIGINAL_BATCH=TECH/"wave9/std5_native_release_candidate_v2/engine/batch.py"
DIAG=V3/"moderator_20261208_1541/LIVE_SEGMENT_CPU_AND_WALL_DIAGNOSTICS.json"
WIRE_BENCH=TECH/"wave9/moderator_perf/WIRE_REUSE_BENCHMARK.json"
TARGET=TECH/"wave9/2010_03_192707/TARGETS.json"
OFFSETS=(248,244)
WALL_SECONDS=120
MAX_RSS=1<<30


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def raw(data):
    return json.dumps(data,ensure_ascii=False,separators=(",",":"),sort_keys=True,allow_nan=False).encode()


def digest(data):
    return sha256(raw(data)).hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def save(path,value):
    with path.open("xb") as output:
        output.write(raw(value)+b"\n")
    return pin(path)


def pin(path):
    with path.open("rb") as f:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(f,"sha256").hexdigest())


def checked(ref, path=None):
    p=Path(ref["path"])
    need((path is None or p==path) and p.resolve(strict=True)==p and pin(p)==ref,"PIN_DRIFT "+str(p))
    return p


def scoped():
    request=load(V3/"REQUEST.json")
    release=load(checked(request["release"],V3/"RELEASE.json"))
    hand=load(V3/"RESULT.json")
    need(hand["sha256_refs"]["request"]==pin(V3/"REQUEST.json") and release["c39"]["sha256"]==
         "33571e7e79601700a213c3b8d8e8ed2c3340d2d9f605346f451b93ad4abf0f38","V3_ORIGINAL_MODEL")
    source_path=SOURCE/"window.parquet"
    source_pin=pin(source_path)
    need(source_pin==release["frozen_frame"]["data"]|dict(path=str(source_path)), "SEALED_SOURCE_MATCHES_APPROVED_BYTES")
    root=load(FROZEN_OUT/"READY.json")
    native=load(checked(root["natives"][0],FROZEN_OUT/str(NATIVE)/"READY.json"))
    approved=[ref for ref in native["blocks"] if Path(ref["path"]).parent.name in {f"block_{i}" for i in OFFSETS}]
    need(len(approved)==2 and root["keys"]==native["keys"]==79632 and len(native["blocks"])==63,"LIVE_ALREADY_ACCEPTED")
    targets=load(TARGET)
    days=targets["targets"][str(NATIVE)]
    need(len(days)==252 and digest({str(NATIVE):days})==request["target_sha256"],"FROZEN_252_DATES")
    return request,release,root,targets,days,approved


def audit(calendar):
    allowed={SOURCE/"window.parquet",Path(calendar)}
    def guard(event,args):
        need(event!="fcntl.flock","NO_PRODUCTION_LOCK")
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        file=Path(os.fsdecode(args[0])).resolve()
        if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need(file.is_relative_to(HERE),"WRITE_OUTSIDE_WAVE11 "+str(file))
        if file.is_relative_to(ROOT) and file.suffix in {".npz",".parquet",".gz",".npy",".zst",".zip"}:
            need(file in allowed or file.is_relative_to(HERE),"PRICE_BODY_OUTSIDE_APPROVED_BOUNDARY "+str(file))
    sys.addaudithook(guard)
