"""Preserve the original 198252 worker and bind its ORDER to the new day/month and Cross release."""
from hashlib import sha256 as _sha256
from pathlib import Path as _Path
from types import ModuleType as _Module

_NEW_HOME = _Path(__file__).resolve().parent
_TECH = _NEW_HOME.parents[2]
_OLD_LANE = _TECH / "next_2011_198252_readonly_recovery_candidate"
_OLD = _OLD_LANE / "future.py"
_OLD_SHA = "148a75bd59dd1870a640a718e0eaa4df113ca8e96bf9eade6b00c04c96c159c5"
_X_PATH = _NEW_HOME.parent / "cross_proof.py"
_X_SHA = "b4ac4aee0caf4595c18d7c1baf13b0054ac4cedbda5a433256d8aa660310b9a0"


def _checked(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or _sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_PRIVATE_198252_RUNTIME_SOURCE_REQUIRED:" + str(path))
    return raw


_X = _Module("_new_198252_cross_guard")
_X.__file__ = str(_X_PATH)
exec(compile(_checked(_X_PATH, _X_SHA), str(_X_PATH), "exec"), vars(_X))


def _require_new_cross(day_month):
    try:
        return _X.bind_predecessor(day_month)
    except _X.Pending as error:
        raise Pending(str(error)) from error


_source = _checked(_OLD, _OLD_SHA).decode()
_replacements = (
    ('SUPPORT = HERE.parent / "next_legacy_reuse_after_198060_candidate/preflight.py"',
     'SUPPORT = _TECH / "next_legacy_reuse_after_198060_candidate/preflight.py"'),
    ('READONLY = HERE / "ACTUAL_PREVIEW.json"', 'READONLY = _OLD_LANE / "ACTUAL_PREVIEW.json"'),
    ('PAIR_ROOT = HERE.parent.parent / "monthly/daily_month_next_after_wave26_candidate"', 'PAIR_ROOT = _X.DAILY_MONTH'),
    ('WAVE26 = HERE.parent.parent / "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"',
     'WAVE26 = _TECH.parent / "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"'),
    ('(Path(__file__).resolve(), SOURCE, HERE / "preflight.py")',
     '(Path(__file__).resolve(), SOURCE, _OLD_LANE / "preflight.py", _X_PATH, _X.DONOR)'),
    ('def predecessor():', 'def _original_day_month_predecessor():'),
    ('def order_contract(attempt):',
     'def predecessor():\n    return _require_new_cross(_original_day_month_predecessor())\n\n\ndef order_contract(attempt):'),
)
for _before, _after in _replacements:
    if _source.count(_before) != 1:
        raise ValueError("ORIGINAL_198252_PATCH_POINT_DRIFT:" + _before)
    _source = _source.replace(_before, _after)
exec(compile(_source, str(_OLD), "exec"), globals())
