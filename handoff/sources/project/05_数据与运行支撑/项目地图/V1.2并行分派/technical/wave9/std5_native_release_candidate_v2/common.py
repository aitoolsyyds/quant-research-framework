"""Paths and immutable controls for one native STD5 release candidate."""
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
WAVE=HERE.parent
PARALLEL=WAVE.parents[1]
ROOT=PARALLEL.parents[2]
FACTOR=ROOT/"因子研究与量化选股"
PIPE=FACTOR/"本地自动流水线_2026-12-03"
SHELF=FACTOR/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
OLD=WAVE/"2010_03_192707"
V1=WAVE/"std5_versioned_candidate_v1"
ENGINE=HERE/"engine"
MODELS=HERE/"models"
OUTPUTS=HERE/"outputs"
STATE=HERE/"state"
REQUEST=HERE/"REQUEST.json"
RELEASE=HERE/"RELEASE.json"
SLOT=HERE/"COORDINATOR_SLOT.json"
GLOBAL_LOCK=PARALLEL/"v12-heavy.lock"
PY=ROOT/".venv-qlib/bin/python"
INSTALLED=PARALLEL/"monthly/wave14/installed/month61-native-standalone-lease-v1"
SCHEDULER=INSTALLED/"scheduler_v2/pipeline.py"
VERSION="PRICE265_STD5_CONSTANT_WINDOW_NATIVE_RELEASE_CANDIDATE_V2"
TASK="price265_std5_v2_2010_03_192707_slice"
NATIVE=192707
DATES=["2010-12-02","2010-12-03","2010-12-06","2010-12-07"]
MODERATOR="REF_REDACTED"


def need(condition,reason):
    if not condition:
        raise ValueError(reason)


def raw_bytes(data):
    return json.dumps(data,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def digest(data):
    return sha256(raw_bytes(data)).hexdigest()


def pin(path):
    with path.open("rb") as stream:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(stream,"sha256").hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def write(path,value):
    with path.open("xb") as stream:
        stream.write(raw_bytes(value)+b"\n")
    return pin(path)


def match(ref):
    path=Path(ref["path"])
    need(path.resolve(strict=True)==path and pin(path)==ref,"PIN_MISMATCH "+str(path))
    return path
