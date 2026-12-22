"""Reuse the sealed Wave18 supervisor for exactly the third archived 2017 segment."""
import ast as _ast
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_WAVE18 = _ROOT.with_name("wave18_2017_00_016_024_after_fiscal_candidate") / "managed.py"
_WAVE18_SHA = "092fd269b580a7e452960d4ced6658b20b46340dff25cffae6605e782bbf7366"
_NEW_PRE = "a3b33ee9a7332dc78949baf759168668105b8da631d9824c83f29b3bc1b806f7"
_NEW_MANIFEST = "d2bd18a708b1cb56c38e32ce7b48fe079f5bf63a32a72161f6d5ea452e2c1db9"


def _replace(raw, old, new, count=1):
    if raw.count(old) != count:
        raise ValueError("WAVE19_EXACT_SEALED_SUPERVISOR_SITE_CHANGED:" + old)
    return raw.replace(old, new)


_raw = _WAVE18.read_bytes()
if _WAVE18.resolve() != _WAVE18 or _sha(_raw).hexdigest() != _WAVE18_SHA:
    raise ValueError("WAVE19_ORIGINAL_WAVE18_SUPERVISOR_CHANGED")
_tree = _ast.parse(_raw)
# The sealed Wave18 adapter emits the complete original supervisor before executing it.
_last = _tree.body.pop()
assert isinstance(_last, _ast.Expr) and _ast.unparse(_last.value) == "exec(compile(_source, str(_ORIGINAL), 'exec'), globals())"
_namespace = {"__file__":str(_WAVE18)}
exec(compile(_tree, str(_WAVE18), "exec"), _namespace)
_code = _namespace["_source"]
_changes = [
    ("016_024", "032_040", 4),
    ("ce0018ad9c54b0e05e4d98658df2f7e575f3bb75e0762a661406c15961876e0e", _NEW_PRE, 1),
    ("5800f1fc9b5f069dd04d9dbd8c71e737aca73cbd86d1c5c438a8b638df3bdf61", _NEW_MANIFEST, 1),
    ('job = queue["jobs"][1]', 'job = queue["jobs"][2]', 1),
    ("[16, 24]", "[32, 40]", 2),
    ('"2017-01-26", "2017-02-16"', '"2017-02-17", "2017-03-13"', 1),
    ("16224, 15", "16224, 13", 2),
    ("[32, 40], 15", "[32, 40], 13", 1),
    ('partial["independent_samples"] == 15', 'partial["independent_samples"] == 13', 1),
    ('"fixed_HELD_samples": 15', '"fixed_HELD_samples": 13', 2),
    ('[prefix, job]', '[prefix, middle, job]', 1),
    ('["000_008", SEGMENT]', '["000_008", "016_024", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 2', 'len(result["validated_groups"]) == 3', 1),
    ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
     '    previous = slot["prior_cross26"]["second_segment"]["completion"]\n'
     '    middle = M.actual_job(orig, queue, queue["jobs"][1], previous, P.SECOND_OWNER)\n'
     '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
    ("wave27_priority_predecessors", "month29_priority_predecessors", 2),
    ("ORIGINAL_WAVE27_AND_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE28_MONTH29_AND_BOTH_CROSS_RELEASES_VERIFIED", 1),
    ("WAIT_FOR_REAL_WAVE27_FORMAL_AND_RELEASE", "WAIT_FOR_REAL_WAVE28_MONTH29_AND_RELEASE", 1),
]
for _before, _after, _count in _changes:
    _code = _replace(_code, _before, _after, _count)
exec(compile(_code, str(_WAVE18), "exec"), globals())
