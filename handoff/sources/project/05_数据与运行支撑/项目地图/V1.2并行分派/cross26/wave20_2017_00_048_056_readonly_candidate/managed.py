"""Run the original Cross26 supervisor for the exact fourth frozen 2017/00 row."""
import ast as _ast
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_PRIOR = _ROOT.with_name("wave19_2017_00_032_040_after_month29_candidate") / "managed.py"
_PRIOR_SHA = "b59cabc52b54d4bac3897b7cf05286d041fa75ff9a0d0ab6f21e698da76db020"
_GATE_SHA = "fed21660e63453c493bfc91cf8bcc2b107ce951240177d762a8262f9b78224c7"
_MANIFEST_SHA = "843ddd2b0b306d0d18805e938571d1c9f280ac6146bb393405a0d13fbf52ad5b"


def _replace(raw, old, new, count):
    if raw.count(old) != count:
        raise ValueError("WAVE20_EXACT_ORIGINAL_SUPERVISOR_SITE_CHANGED:" + old)
    return raw.replace(old, new)


_raw = _PRIOR.read_bytes()
if _PRIOR.resolve() != _PRIOR or _sha(_raw).hexdigest() != _PRIOR_SHA:
    raise ValueError("WAVE20_PINNED_SEGMENT_SUPERVISOR_CHANGED")
_tree = _ast.parse(_raw)
_end = _tree.body.pop()
assert isinstance(_end, _ast.Expr) and _ast.unparse(_end.value) == "exec(compile(_code, str(_WAVE18), 'exec'), globals())"
_namespace = {"__file__": str(_PRIOR)}
exec(compile(_tree, str(_PRIOR), "exec"), _namespace)
_code = _namespace["_code"]
_changes = (
    ("032_040", "048_056", 4),
    ("a3b33ee9a7332dc78949baf759168668105b8da631d9824c83f29b3bc1b806f7", _GATE_SHA, 1),
    ("d2bd18a708b1cb56c38e32ce7b48fe079f5bf63a32a72161f6d5ea452e2c1db9", _MANIFEST_SHA, 1),
    ('CANDIDATE / "preflight.py"', 'CANDIDATE / "gate.py"', 2),
    ('job = queue["jobs"][2]', 'job = queue["jobs"][3]', 1),
    ("[32, 40]", "[48, 56]", 2),
    ('"2017-02-17", "2017-03-13"', '"2017-03-14", "2017-04-04"', 1),
    ("16224, 13", "16224, 15", 2),
    ("[48, 56], 13", "[48, 56], 15", 1),
    ('partial["independent_samples"] == 13', 'partial["independent_samples"] == 15', 1),
    ('"fixed_HELD_samples": 13', '"fixed_HELD_samples": 15', 2),
    ('[prefix, middle, job]', '[prefix, middle, previous_job, job]', 1),
    ('["000_008", "016_024", SEGMENT]', '["000_008", "016_024", "032_040", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 3', 'len(result["validated_groups"]) == 4', 1),
    ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
     '    retained = slot["prior_cross26"]["third_segment"]["completion"]\n'
     '    previous_job = M.actual_job(orig, queue, queue["jobs"][2], retained, P.THIRD_OWNER)\n'
     '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
    ("month29_priority_predecessors", "wave29_priority_predecessors", 2),
    ("ORIGINAL_WAVE28_MONTH29_AND_BOTH_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE29_FORMAL134_AND_THREE_CROSS_RELEASES_VERIFIED", 1),
    ("WAIT_FOR_REAL_WAVE28_MONTH29_AND_RELEASE", "WAIT_FOR_REAL_WAVE29_FORMAL134_AND_RELEASE", 1),
)
for _before, _after, _count in _changes:
    _code = _replace(_code, _before, _after, _count)
exec(compile(_code, str(_PRIOR), "exec"), globals())
