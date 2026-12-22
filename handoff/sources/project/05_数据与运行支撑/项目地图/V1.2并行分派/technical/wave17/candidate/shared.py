"""Paths, local receipts, and immutable input pins for Wave17."""
import hashlib
import json
from pathlib import Path

WAVE = Path(__file__).resolve().parents[1]
TECH = WAVE.parent
PROJECT = WAVE.parents[4]
FACTORS = PROJECT / "因子研究与量化选股"
PIPE = FACTORS / "本地自动流水线_2026-12-03"
GOAL = FACTORS / "Goal接手推进_2026-12-03"
ANNUAL = PIPE / "technical_adapter/price265_full_native_adapter_v1"
WIRE = PIPE / "tech265_capacity_checkpoint_wire_v2"
CAPACITY = GOAL / "tech265_51block_continuation_v2"
NS2 = GOAL / "technical_ns2_production_candidate_v3"
SCOPE = WAVE / "MODERATOR_SCOPE.json"
PYTHON = PROJECT / ".venv-qlib/bin/python"
MEMORY_CAP = 1 << 30
DISK_RESERVE = 8 << 30
THREAD_ENV = ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "POLARS_MAX_THREADS", "MKL_NUM_THREADS",
              "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS", "BLIS_NUM_THREADS")


def need(condition, detail):
    if not condition:
        raise ValueError(detail)


def wire(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    path = Path(path)
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return dict(path=str(path), bytes=path.stat().st_size, sha256=digest)


def checked(ref, path=None):
    target = Path(ref["path"])
    if not target.is_absolute():
        target = PROJECT / target
    need(target.resolve(strict=True) == target and (path is None or target == path),
         "Unexpected pinned path " + str(target))
    live = pin(target)
    need(live["bytes"] == ref["bytes"] and live["sha256"] == ref["sha256"], "Pin drift " + str(target))
    return target


def write(path, value):
    with path.open("xb") as stream:
        stream.write(wire(value) + b"\n")
    return pin(path)
