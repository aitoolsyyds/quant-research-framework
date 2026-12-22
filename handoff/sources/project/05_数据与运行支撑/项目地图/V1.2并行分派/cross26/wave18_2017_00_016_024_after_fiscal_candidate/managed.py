"""Reuse the sealed Cross26 original supervisor at the next frozen queue row."""
from hashlib import sha256 as _digest
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_ORIGINAL = _ROOT.with_name("wave17_2017_00_after_daily_month_candidate") / "managed_first_segment_candidate/managed.py"
_ORIGINAL_SHA = "be879a76f31e50fe90be95db0812ab039c2fe1cb0b59dc0f00baef7e0edcccdd"
_PREFLIGHT_SHA = "ce0018ad9c54b0e05e4d98658df2f7e575f3bb75e0762a661406c15961876e0e"
_PREFLIGHT_RELEASE_SHA = "5800f1fc9b5f069dd04d9dbd8c71e737aca73cbd86d1c5c438a8b638df3bdf61"


def _replace(source, old, new, count):
    if source.count(old) != count:
        raise ValueError("WAVE18_PINNED_CROSS26_ADAPTER_SITE_DRIFT:" + old)
    return source.replace(old, new)


_raw = _ORIGINAL.read_bytes()
if _ORIGINAL.resolve() != _ORIGINAL or _digest(_raw).hexdigest() != _ORIGINAL_SHA:
    raise ValueError("WAVE18_PINNED_CROSS26_ORIGINAL_SOURCE_DRIFT")
_source = _raw.decode()
_rewrites = (
    ('000_008', '016_024', 4),
    ("CANDIDATE = HERE.parent", "CANDIDATE = HERE", 1),
    ("CANDIDATE / \"CANDIDATE_RELEASE.json\"", "HERE / \"PREFLIGHT_RELEASE.json\"", 2),
    ('PREFLIGHT_SHA = "8cd46f0bd5dafed555026d37fe4330677edd1328fc04b4d2c4cb3daa38b8b18c"',
     f'PREFLIGHT_SHA = "{_PREFLIGHT_SHA}"', 1),
    ('PREFLIGHT_RELEASE_SHA = "21abed5b07db0ecc672582bac35f0a5ddabe47778a81f77b9b3df610a856755b"',
     f'PREFLIGHT_RELEASE_SHA = "{_PREFLIGHT_RELEASE_SHA}"', 1),
    ('queue["jobs"][0]', 'queue["jobs"][1]', 1),
    ('[job, *queue["jobs"][1:]]', '[prefix, job]', 1),
    ('"allowed_segments": [SEGMENT]', '"allowed_segments": ["000_008", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 1', 'len(result["validated_groups"]) == 2', 1),
    ('    home = P.FUTURE_OWNER' + "\n" + '    job = M.bind_owner(frozen, home)', 
     '    prior = slot["prior_cross26"]["first_segment"]["completion"]\n'
     '    prefix = M.actual_job(orig, queue, queue["jobs"][0], prior, P.O.FUTURE_OWNER)\n'
     '    home = P.FUTURE_OWNER\n'
     '    job = M.bind_owner(frozen, home)', 1),
    ('actual_daily_month_predecessor', 'wave27_priority_predecessors', 2),
    ('"daily_month"', '"predecessors"', 4),
    ('ORIGINAL_DAILY_MONTH_FORMAL_RELEASE_VERIFIED', 'ORIGINAL_WAVE27_AND_CROSS_RELEASES_VERIFIED', 1),
    ('WAIT_FOR_RESOLVED_ORIGINAL_DAILY_MONTH_AND_RELEASE', 'WAIT_FOR_REAL_WAVE27_FORMAL_AND_RELEASE', 1),
    ('daily_month_real_release', 'latest_real_predecessor_release', 2),
    ('archived_first_plan', 'archived_next_plan', 1),
    ('16484', '16224', 7),
    ('[0, 8]', '[16, 24]', 2),
    ('16, "2017-01-03", "2017-01-25"', '16, "2017-01-26", "2017-02-16"', 1),
    ('16224, 46', '16224, 15', 2),
    ('[16, 24], 46', '[16, 24], 15', 1),
    ('partial["independent_samples"] == 46', 'partial["independent_samples"] == 15', 1),
    ('"fixed_HELD_samples": 46', '"fixed_HELD_samples": 15', 2),
)
for _old, _new, _count in _rewrites:
    if _count:
        _source = _replace(_source, _old, _new, _count)
exec(compile(_source, str(_ORIGINAL), "exec"), globals())
