"""Run original Cross26 supervision with the one sealed board-recovery predecessor."""
from hashlib import sha256 as _sha256
from pathlib import Path as _Path
from types import ModuleType as _Module

_ROOT = _Path(__file__).resolve().parent
_ORIGINAL = _ROOT.parent / "managed_first_segment_candidate/managed.py"
_ORIGINAL_SHA = "be879a76f31e50fe90be95db0812ab039c2fe1cb0b59dc0f00baef7e0edcccdd"
_NATIVE_PREFLIGHT_SHA = "3768735e7542b069478e9dbbf4389e1ec500406d64b1ad63beb3facd19120b3b"
_NATIVE_RELEASE_SHA = "f63c50ab01b928eb6303392b321b8ed14c030b4d1a6d676f477062f8b2c64459"


def _sealed(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or _sha256(raw).hexdigest() != digest:
        raise ValueError("SEALED_CROSS2017_SOURCE_DRIFT:" + str(path))
    return raw


def _exact_replace(source, before, after, count):
    if source.count(before) != count:
        raise ValueError("ORIGINAL_CROSS2017_PATCH_POINT_DRIFT:" + before)
    return source.replace(before, after)


_preflight_path = _ROOT / "native_preflight.py"
_adapter = _Module("_cross2017_exact_native_retry_preflight")
_adapter.__file__ = str(_preflight_path)
exec(compile(_sealed(_preflight_path, _NATIVE_PREFLIGHT_SHA), str(_preflight_path), "exec"), vars(_adapter))
_bridge = _adapter.pair_bridge()
_retry_preflight, _ = _bridge.load_original()
vars(_retry_preflight).update(_bridge.pair_paths(_bridge.NEW))

_source = _sealed(_ORIGINAL, _ORIGINAL_SHA).decode()
_replacements = (
    ('P = load_exact(CANDIDATE / "preflight.py", PREFLIGHT_SHA, "_original_cross26_2017_read_only_preflight")',
     'P = _retry_preflight', 1),
    ('CANDIDATE / "preflight.py"', 'HERE / "native_preflight.py"', 1),
    ('CANDIDATE / "CANDIDATE_RELEASE.json"', 'HERE / "PREFLIGHT_RELEASE.json"', 2),
    ('PREFLIGHT_SHA = "8cd46f0bd5dafed555026d37fe4330677edd1328fc04b4d2c4cb3daa38b8b18c"',
     f'PREFLIGHT_SHA = "{_NATIVE_PREFLIGHT_SHA}"', 1),
    ('PREFLIGHT_RELEASE_SHA = "21abed5b07db0ecc672582bac35f0a5ddabe47778a81f77b9b3df610a856755b"',
     f'PREFLIGHT_RELEASE_SHA = "{_NATIVE_RELEASE_SHA}"', 1),
)
for _old, _new, _count in _replacements:
    _source = _exact_replace(_source, _old, _new, _count)
exec(compile(_source, str(_ORIGINAL), "exec"), globals())
