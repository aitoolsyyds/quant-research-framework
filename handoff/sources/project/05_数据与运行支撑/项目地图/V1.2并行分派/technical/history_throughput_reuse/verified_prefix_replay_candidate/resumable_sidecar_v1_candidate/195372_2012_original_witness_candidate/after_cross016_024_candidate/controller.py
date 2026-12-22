"""Use the original single-line controller with the newer immutable predecessor proof."""
from hashlib import sha256 as _sha
from pathlib import Path as _Path
from types import ModuleType as _Module

_V2 = _Path(__file__).resolve().parent
_ORIGINAL_ROOT = _V2.parent
_ORIGINAL = _ORIGINAL_ROOT / "controller.py"
_ORIGINAL_SHA = "76278afba71613a376b43d4d90049de507bf40141948c2181738892830a20d43"
_PRED = _V2 / "predecessor.py"
_PRED_SHA = "ece0909d3403226c6d52f7aff6f266dba31d9e9231d8057d1e33186927274c57"


def _sealed(path, checksum):
    raw = path.read_bytes()
    if path.resolve() != path or _sha(raw).hexdigest() != checksum:
        raise ValueError("EXACT_195372_CONTROLLER_V2_SOURCE_DRIFT:" + str(path))
    return raw


_PREDECESSOR = _Module("_actual_cross016_024_then_195372_predecessor")
_PREDECESSOR.__file__ = str(_PRED)
exec(compile(_sealed(_PRED, _PRED_SHA), str(_PRED), "exec"), vars(_PREDECESSOR))
_original = _sealed(_ORIGINAL, _ORIGINAL_SHA).decode()
changes = (
    ("HERE = Path(__file__).resolve().parent", "HERE = _ORIGINAL_ROOT"),
    ("import predecessor as P", "P = _PREDECESSOR"),
    ('ENTRY = HERE / "controller.py"', 'ENTRY = _V2 / "controller.py"'),
    ('pin(HERE / "predecessor.py")', 'pin(_PRED)'),
    ('        return {"status": "UNSIGNED_195372_FUTURE_SLOT_FIELDS", "slot_fields": settings(), "formal_credit": 0}, 0',
     '        fields = settings()\n        P.preview_idle()\n'
     '        return {"status": "UNSIGNED_195372_FUTURE_SLOT_FIELDS", "slot_fields": fields, "formal_credit": 0}, 0'),
)
for before, after in changes:
    if _original.count(before) != 1:
        raise ValueError("ORIGINAL_SINGLE_LANE_SCOPE_PATCH_POINT_DRIFT:" + before)
    _original = _original.replace(before, after)
exec(compile(_original, str(_ORIGINAL), "exec"), globals())
