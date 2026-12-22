"""Frozen code bindings and bounded local artifacts for monthly two-source work."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile

HERE = Path(__file__).resolve().parent
MIB = 1 << 20
FAMILY = "MONTHLY_MOM2"
VERSION = "OWN_MONTH_STRICT_SPLIT_PRICE_VOLUME_PREPARED_V1"
SOURCES = ("OSAP:2026.10:MomRev", "OSAP:2026.10:MomVol")
STAGE = "calculation_correctness_only"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, cap):
    path = Path(path)
    require(path.is_absolute() and path.resolve() == path and path.is_file(), "EXACT_LOCAL_FILE")
    with path.open("rb") as handle:
        raw = handle.read(cap + 1)
    require(len(raw) <= cap, "LOCAL_ARTIFACT_BYTE_CAP")
    return {"path": str(path), "sha256": sha(raw), "bytes": len(raw)}, raw


def doc(path, cap=MIB):
    pin, raw = read(path, cap)
    return pin, json.loads(raw)


def publish(path, value):
    raw = wire(value)
    path = Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            os.link(tmp, path)
        finally:
            tmp.unlink()
    return {"path": str(path), "bytes": len(raw), "sha256": sha(raw)}


def frozen_module(name, pin):
    actual, raw = read(pin["path"], MIB)
    require(actual == pin, "FROZEN_MODULE_DRIFT:" + name)
    spec = importlib.util.spec_from_file_location(name, pin["path"])
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, pin["path"], "exec"), module.__dict__)
    return module
