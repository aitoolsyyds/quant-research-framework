"""Exact paths and identities for the isolated native 192707 repair."""
from datetime import datetime, timezone
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
PARALLEL = WAVE.parents[1]
ROOT = PARALLEL.parents[2]
FACTOR = ROOT / "因子研究与量化选股"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
ORIGINAL = WAVE / "2010_03_192707"
BASELINE = ORIGINAL / "runs/192707"
V1 = WAVE / "std5_versioned_candidate_v1"
V2 = WAVE / "std5_native_release_candidate_v2"
ENGINE = HERE / "engine"
STATE = HERE / "state"
OUTPUTS = HERE / "outputs"
LIVE = OUTPUTS / "native_year"
REHEARSAL = OUTPUTS / "rehearsal"
V2_REPLAY = OUTPUTS / "rehearsal_v2_slice"
REQUEST = HERE / "REQUEST.json"
RELEASE = HERE / "RELEASE.json"
EXPECTED = HERE / "STD_EXPECTED.json"
PACKAGE = HERE / "PACKAGE.json"
CONFIG = HERE / "CONFIG.json"
POLICY = HERE / "POLICY.json"
SLOTS = HERE / "slots"
ACTIVE = HERE / "ACTIVE_SLOT.json"
LOCK = PARALLEL / "v12-heavy.lock"
PY = ROOT / ".venv-qlib/bin/python"
SCHEDULER = PARALLEL / "monthly/wave14/installed/month61-native-standalone-lease-v1/scheduler_v2/pipeline.py"
MODERATOR = "REF_REDACTED"
VERSION = "PRICE265_STD5_CONSTANT_WINDOW_NATIVE_YEAR_CANDIDATE_V3"
TASK = "price265_std5_v3_2010_03_192707"
FIXTURE_TASK = TASK + "_rehearsal"
NATIVE = 192707
SECURITY = "SHARADAR:192707"
FIELDS = ("period_id", "security_id", "source_id", "component_id")
STD = ("QLIB::STD", "QLIB::STD")
MAX_PHASE_BLOCKS = 12
PHASE_LIMIT = 600
CHECK_ALLOWANCE = 300
STOP_BUFFER = 20
TOL = {"abs": 1e-12, "rel": 1e-12}
STAGE = {"schema_version": 1, "stage": "calculation_correctness_only", "efficacy_authorized": False}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def encoded(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def digest(data):
    return sha256(encoded(data)).hexdigest()


def pin(path):
    with path.open("rb") as stream:
        return dict(path=str(path), bytes=path.stat().st_size, sha256=file_digest(stream, "sha256").hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    with path.open("xb") as stream:
        stream.write(encoded(value) + b"\n")
    return pin(path)


def match(ref):
    path = Path(ref["path"])
    need(path.resolve(strict=True) == path and pin(path) == ref, "PIN_MISMATCH " + str(path))
    return path


def now():
    return datetime.now(timezone.utc)


def offset_order(days):
    return list(reversed(range(0, len(days), 4)))


def binding(req):
    return dict(schedule=req["target_sha256"], input=req["input_manifest_sha256"], mode=req["mode"],
                format="NATIVE_SHARED_COMPACT_V1", chunk_days=4, scope=[NATIVE])


def file_id(path):
    s = path.stat()
    return dict(path=str(path), device=s.st_dev, inode=s.st_ino)
