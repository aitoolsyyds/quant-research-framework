"""Delegate to the original 2012 supervisor and replace only the A reader for 195372."""
from hashlib import sha256 as _sha256
from importlib.util import module_from_spec as _module_from_spec, spec_from_file_location as _spec
from pathlib import Path as _Path
import sys as _sys

_CANDIDATE = _Path(__file__).resolve().parent
_LEGACY = _CANDIDATE.parents[3] / "next_legacy_reuse_after_198060_candidate"
_SOURCE = _LEGACY / "future.py"
_PREFLIGHT = _LEGACY / "preflight.py"
_SOURCE_SHA = "50a2c19d8dc925bef6007b3484fd14f02dc302f0493b2724b2947d5991aaac8a"
_PREFLIGHT_SHA = "b0a768817b8f0b3ecbc485a07c15e4ebbf6fa72955574f0d69c8238755ee6dfe"
_ADAPTER_SHA = "dc21e6207c1283b9af64a0d4d8260f0aab3ad6530042089819de88177e21c3e7"
_AUTHORITY_SHA = "30334e149f9d74e248ea4ff2039b391eb7f60502112c0550508296b9283d3a46"


def _sealed(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or _sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_195372_CANDIDATE_SOURCE_REQUIRED:" + str(path))
    return raw


def _load(path, name, digest):
    _sealed(path, digest)
    spec = _spec(name, path)
    m = _module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


_pref = _load(_PREFLIGHT, "preflight", _PREFLIGHT_SHA)
_sys.modules["preflight"] = _pref
_side = _load(_CANDIDATE / "resume_adapter.py", "_bound_195372_c140_replay_adapter", _ADAPTER_SHA)


def _approval():
    scope, contract, _, _ = _side.bundle()
    expected = _side.current_authority(scope, contract)
    if expected["sha256"] != _AUTHORITY_SHA:
        raise ValueError("EXACT_SEALED_195372_AUTHORITY_REQUIRED")
    return expected


_original = _sealed(_SOURCE, _SOURCE_SHA).decode()
_replacements = (
    ("TECHNICAL = HERE.parent", "HERE = _CANDIDATE\nTECHNICAL = _LEGACY.parent"),
    ('ref, raw = exact(HERE / f"PREFLIGHT_{year}_{native}.json")',
     'need(year == "2012" and native == 195372, "ONLY_FROZEN_195372_2012_PRODUCTION_SCOPE")\n'
     '    ref, raw = exact(_LEGACY / f"PREFLIGHT_{year}_{native}.json")'),
    ('"candidate_code": [pin(HERE / "future.py"), pin(HERE / "preflight.py")],',
     '"candidate_code": [pin(HERE / "future.py"), pin(_PREFLIGHT), pin(_SOURCE),\n'
     '                           pin(HERE / "resume_adapter.py"), pin(HERE.parent / "sidecar.py")],\n'
     '        "sidecar_authority": _approval(),'),
    ('result = (run_a(plan, module(adapter_path, "_original_year_compute_adapter")) if role == "compute"\n'
     '              else run_b(plan, bind_original_b(adapter_path)))',
     'if role == "compute":\n'
     '        original_adapter = module(adapter_path, "_original_year_compute_adapter")\n'
     '        events = []\n'
     '        approved = _approval()\n'
     '        result = run_a(plan, _side.wired_A(original_adapter, approved, events))\n'
     '        write(home / "SIDECAR_READBACK_A.json", {"authority": approved, "events": events, "formal_credit": 0})\n'
     '    else:\n'
     '        result = run_b(plan, bind_original_b(adapter_path))'),
)
for _before, _after in _replacements:
    if _original.count(_before) != 1:
        raise ValueError("ORIGINAL_195372_SUPERVISOR_ADAPT_POINT_DRIFT:" + _before)
    _original = _original.replace(_before, _after)
exec(compile(_original, str(_SOURCE), "exec"), globals())
