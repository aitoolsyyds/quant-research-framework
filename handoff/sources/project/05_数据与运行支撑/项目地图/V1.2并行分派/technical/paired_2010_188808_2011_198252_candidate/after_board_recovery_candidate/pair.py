"""Original two-lane supervisor using the sealed recovery predecessor in both orders."""
from hashlib import sha256 as _sha256
from pathlib import Path as _Path

_RETRY_DIR = _Path(__file__).resolve().parent
_TECH = _RETRY_DIR.parents[1]
_OLD_LANE = _TECH / "next_2011_198252_readonly_recovery_candidate"
_OLD = _RETRY_DIR.parent / "pair.py"
_OLD_SHA = "8dffd0e3cb9b4cf1ce4c8acc508e9e40f395229ccca3484a9a49a7d3519a92d5"
_LANE11_SHA = "bf904af17521b694adc76d4e985973db9a1f281b28262c565c83850873924292"
_raw = _OLD.read_bytes()
if _OLD.resolve() != _OLD or _sha256(_raw).hexdigest() != _OLD_SHA:
    raise ValueError("EXACT_ORIGINAL_PAIR_SOURCE_REQUIRED")
_source = _raw.decode()
_replacements = (
    ('T10 = HERE.parent / "history_throughput_reuse/188808_bucket08_cold_resume_candidate"',
     'T10 = _TECH / "history_throughput_reuse/188808_bucket08_cold_resume_candidate"'),
    ('T11 = HERE.parent / "next_2011_198252_readonly_recovery_candidate"', 'T11 = HERE / "lane2011"'),
    ('LOCK = HERE.parent.parent / "v12-heavy.lock"', 'LOCK = _TECH.parent / "v12-heavy.lock"'),
    ('RUN11: "148a75bd59dd1870a640a718e0eaa4df113ca8e96bf9eade6b00c04c96c159c5"', f'RUN11: "{_LANE11_SHA}"'),
    ('T11 / "MANAGED_RELEASE.json"', '_OLD_LANE / "MANAGED_RELEASE.json"'),
)
for _before, _after in _replacements:
    if _source.count(_before) != 1:
        raise ValueError("ORIGINAL_PAIR_PATCH_POINT_DRIFT:" + _before)
    _source = _source.replace(_before, _after)
exec(compile(_source, str(_OLD), "exec"), globals())
