"""Local identities and pinned readers for the six single-security daily factors."""
from __future__ import annotations

from datetime import datetime
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PIPELINE = HERE.parent
BOARD = PIPELINE.parent
NUM = BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL = BOARD / "中控/新中控接手_2026-12-01"
C47 = NUM / "C_REAL动态截面34接入_v47"
SUPPLY = NUM / "D_剩余39共享输入适配_v67/supply.py"
CARRIER = PIPELINE / "technical_adapter/price_production_real"
STAGE = "calculation_correctness_only"
VERSION = "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
SOURCES = {
    "FORMULAIC101:006": (10, ("open", "volume")),
    "FORMULAIC101:023": (20, ("high",)),
    "FORMULAIC101:026": (11, ("high", "volume")),
    "FORMULAIC101:035": (33, ("close", "high", "low", "volume")),
    "FORMULAIC101:053": (10, ("close", "high", "low")),
    "FORMULAIC101:054": (1, ("open", "close", "high", "low")),
}
UNITS = {s:("USD_SPLIT_SNAPSHOT_SHARE" if s == "FORMULAIC101:023" else "dimensionless") for s in SOURCES}
STATE_CODES = {"EXCLUDED":0,"ELIGIBLE":1,"UNKNOWN":2}
CAPS = dict(logical_input_bytes=96*2**20, active_arrow_bytes=64*2**20,
            rss_bytes=1024*2**20, output_bytes=64*2**20, threads=2,
            min_free_disk_bytes=8*2**30, control_bytes=32*2**20)


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def clock(v):
    v = datetime.fromisoformat(v) if isinstance(v, str) else v
    need(isinstance(v, datetime) and v.utcoffset() is not None, "explicit_aware_clock")
    return v


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def pin(path, raw=None):
    path=Path(path)
    if raw is None:
        raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def consume(ref, cap=8*2**20):
    path=Path(ref["path"])
    need(path.is_absolute() and path.resolve()==path and path.is_relative_to(BOARD) and
         not any(part.startswith("dependency_windows") for part in path.parts) and
         type(ref["bytes"]) is int and 0<=ref["bytes"]<=cap, ("pin_path_or_budget",path))
    before=path.stat()
    need(before.st_size==ref["bytes"], ("pin_size",path))
    with path.open("rb") as stream:
        raw=stream.read(ref["bytes"]+1)
    after=path.stat()
    need((before.st_size,before.st_mtime_ns,before.st_ino)==(after.st_size,after.st_mtime_ns,after.st_ino)
         and pin(path,raw)==ref, ("pin_content",path))
    return raw


def document(ref):
    return json.loads(consume(ref))


def load(ref,name):
    raw=consume(ref)
    spec=importlib.util.spec_from_file_location(name,ref["path"])
    module=importlib.util.module_from_spec(spec)
    sys.modules[name]=module
    exec(compile(raw,ref["path"],"exec"),module.__dict__)
    return module


def save(path,value):
    with Path(path).open("xb") as stream:
        stream.write(wire(value)+b"\n")
    return pin(path)


def key(row):
    return [row["period_id"],row["native_security_id"],row["source_id"],row["component_id"]]


def head(body):
    need(body["schema_version"]==1 and body["stage"]==STAGE and
         body["efficacy_authorized"] is False, "calculation_only")
