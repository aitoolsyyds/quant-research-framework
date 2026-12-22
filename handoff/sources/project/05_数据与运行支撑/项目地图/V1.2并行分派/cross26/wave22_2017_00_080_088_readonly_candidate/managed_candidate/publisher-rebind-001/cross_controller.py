"""Run the exact prior original Cross supervisor for frozen 2017/00 offsets 080_088."""
import ast as _ast
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_PRIOR = _ROOT.parent.with_name("wave21_2017_00_064_072_readonly_candidate") / "managed_candidate/managed.py"
_PRIOR_SHA = "acb483fd573fe54248a9cb22cccf7fae7d2dea9aec44faee4db94fdbc33ed40b"
_GATE_SHA = "ef1d956807dde08f05ef169caaaa67e3ad71f158ee2daaaa87d2a4e2e78d1e2d"
_GATE_RELEASE_SHA = "6649b6905076d9b57161d8dbaa475418be47220818d53ac818b34831d77a4e38"


def _replace(raw, old, new, count):
    if raw.count(old) != count:
        raise ValueError("WAVE22_EXACT_ORIGINAL_SUPERVISOR_SITE_CHANGED:" + old)
    return raw.replace(old, new)


_raw = _PRIOR.read_bytes()
if _PRIOR.resolve() != _PRIOR or _sha(_raw).hexdigest() != _PRIOR_SHA:
    raise ValueError("WAVE22_PINNED_WAVE21_SUPERVISOR_CHANGED")
_tree = _ast.parse(_raw)
_end = _tree.body.pop()
if not isinstance(_end, _ast.Expr) or _ast.unparse(_end.value) != "exec(compile(_code, str(_PRIOR), 'exec'), globals())":
    raise ValueError("WAVE22_WAVE21_SUPERVISOR_EXPORT_CHANGED")
_namespace = {"__file__": str(_PRIOR)}
exec(compile(_tree, str(_PRIOR), "exec"), _namespace)
_code = _namespace["_code"]
_changes = (
    ("064_072", "080_088", 4),
    ("d5ced7e9704848a3f0a4bff76174767228b3b5cb9d088970db80723fef7af6b3", _GATE_SHA, 1),
    ("627e5b6f7b334d2b530887b0cc5e966abe4937d4b4765218ecbcfe4c6ff4f5cf", _GATE_RELEASE_SHA, 1),
    ('CANDIDATE / "preflight.py"', 'CANDIDATE / "gate.py"', 2),
    ('job = queue["jobs"][4]', 'job = queue["jobs"][5]', 1),
    ("[64, 72]", "[80, 88]", 2),
    ('"2017-04-05", "2017-04-27"', '"2017-04-28", "2017-05-19"', 1),
    ("15808", "15652", 7),
    ("15652, 15", "15652, 21", 2),
    ("[80, 88], 15,", "[80, 88], 21,", 1),
    ('partial["independent_samples"] == 15', 'partial["independent_samples"] == 21', 1),
    ('"fixed_HELD_samples": 15', '"fixed_HELD_samples": 21', 2),
    ('[prefix, middle, previous_job, fourth_job, job]', '[prefix, middle, previous_job, fourth_job, fifth_job, job]', 1),
    ('["000_008", "016_024", "032_040", "048_056", SEGMENT]',
     '["000_008", "016_024", "032_040", "048_056", "064_072", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 5', 'len(result["validated_groups"]) == 6', 1),
    ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
     '    retained_fifth = slot["prior_cross26"]["fifth_segment"]["completion"]\n'
     '    fifth_job = M.actual_job(orig, queue, queue["jobs"][4], retained_fifth, P.FIFTH_OWNER)\n'
     '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
    ("wave30_priority_predecessors", "wave31_priority_predecessors", 2),
    ("ORIGINAL_WAVE30_FORMAL136_AND_FOUR_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE31_FORMAL138_AND_FIVE_CROSS_RELEASES_VERIFIED", 1),
    ("WAIT_FOR_REAL_WAVE30_FORMAL136_AND_RELEASE", "WAIT_FOR_REAL_WAVE31_FORMAL138_AND_RELEASE", 1),
    ('"-I", "-B", str(ENTRY), "native-child"', '"-I", "-B", "-u", str(ENTRY), "native-child"', 1),
)
for _old, _new, _count in _changes:
    _code = _replace(_code, _old, _new, _count)
exec(compile(_code, str(_PRIOR), "exec"), globals())
