"""Use the original Cross26 follower with the separately sealed recovery-stage entry."""
from hashlib import sha256 as _sha256
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_ORIGINAL = _ROOT.parent / "managed_first_segment_candidate/follow.py"
_ORIGINAL_SHA = "dcb0a5f70220a35c9bd6af3545f492cc06b23471fa448f6eded99a7ea121cfc4"
_MANAGED_SHA = "c52cb0619fcc1723ff10a1a6972056e0d3c1e7be368b2853ba72082baf256af6"
_READBACK_SHA = "8e4977feba6a447bbebd565edaf233a9a5b18a520b652a2c31701c6fda09141b"
_raw = _ORIGINAL.read_bytes()
if _ORIGINAL.resolve() != _ORIGINAL or _sha256(_raw).hexdigest() != _ORIGINAL_SHA:
    raise ValueError("EXACT_ORIGINAL_CROSS2017_FOLLOW_SOURCE_REQUIRED")
_source = _raw.decode()
for _old, _new in ((
    'MANAGED_SHA = "be879a76f31e50fe90be95db0812ab039c2fe1cb0b59dc0f00baef7e0edcccdd"',
    f'MANAGED_SHA = "{_MANAGED_SHA}"'), (
    'READBACK_SHA = "54047b71633318722c551b8e2023c79fc2fccb78ddebd68b6e354a3edd19dcca"',
    f'READBACK_SHA = "{_READBACK_SHA}"')):
    if _source.count(_old) != 1:
        raise ValueError("ORIGINAL_CROSS2017_FOLLOW_PATCH_POINT_DRIFT")
    _source = _source.replace(_old, _new)
exec(compile(_source, str(_ORIGINAL), "exec"), globals())
