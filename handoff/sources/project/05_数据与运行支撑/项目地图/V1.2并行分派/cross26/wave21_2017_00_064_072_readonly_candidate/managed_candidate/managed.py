"""Reuse the actual Wave20 original supervisor at frozen 2017/00 offsets 064_072."""
import ast as _ast
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_PRIOR = _ROOT.parent.with_name("wave20_2017_00_048_056_readonly_candidate") / "managed.py"
_PRIOR_SHA = "8ccae576d1c32ff7dc43d5dc0529374fb0574ac9a3bde01f8dbecc2e9a798184"
_GATE_SHA = "d5ced7e9704848a3f0a4bff76174767228b3b5cb9d088970db80723fef7af6b3"
_GATE_RELEASE_SHA = "627e5b6f7b334d2b530887b0cc5e966abe4937d4b4765218ecbcfe4c6ff4f5cf"


def _replace(raw, old, new, count):
    if raw.count(old) != count:
        raise ValueError("WAVE21_EXACT_ORIGINAL_SUPERVISOR_SITE_CHANGED:" + old)
    return raw.replace(old, new)


_raw = _PRIOR.read_bytes()
if _PRIOR.resolve() != _PRIOR or _sha(_raw).hexdigest() != _PRIOR_SHA:
    raise ValueError("WAVE21_PINNED_WAVE20_SUPERVISOR_CHANGED")
_tree = _ast.parse(_raw)
_end = _tree.body.pop()
if not isinstance(_end, _ast.Expr) or _ast.unparse(_end.value) != "exec(compile(_code, str(_PRIOR), 'exec'), globals())":
    raise ValueError("WAVE21_WAVE20_SUPERVISOR_EXPORT_CHANGED")
_namespace = {"__file__": str(_PRIOR)}
exec(compile(_tree, str(_PRIOR), "exec"), _namespace)
_code = _namespace["_code"]
_changes = (
    ("048_056", "064_072", 4),
    ("CROSS = CANDIDATE.parent", "CROSS = CANDIDATE.parent.parent", 1),
    ("fed21660e63453c493bfc91cf8bcc2b107ce951240177d762a8262f9b78224c7", _GATE_SHA, 1),
    ("843ddd2b0b306d0d18805e938571d1c9f280ac6146bb393405a0d13fbf52ad5b", _GATE_RELEASE_SHA, 1),
    ('CANDIDATE / "gate.py"', 'CANDIDATE / "preflight.py"', 2),
    ('"-B", code["path"]]', '"-B", code["path"], "--controller-live"]', 1),
    ('job = queue["jobs"][3]', 'job = queue["jobs"][4]', 1),
    ("[48, 56]", "[64, 72]", 2),
    ('"2017-03-14", "2017-04-04"', '"2017-04-05", "2017-04-27"', 1),
    ("16224", "15808", 7),
    ('[prefix, middle, previous_job, job]', '[prefix, middle, previous_job, fourth_job, job]', 1),
    ('["000_008", "016_024", "032_040", SEGMENT]', '["000_008", "016_024", "032_040", "048_056", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 4', 'len(result["validated_groups"]) == 5', 1),
    ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
     '    retained_fourth = slot["prior_cross26"]["fourth_segment"]["completion"]\n'
     '    fourth_job = M.actual_job(orig, queue, queue["jobs"][3], retained_fourth, P.FOURTH_OWNER)\n'
     '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
    ("wave29_priority_predecessors", "wave30_priority_predecessors", 2),
    ("ORIGINAL_WAVE29_FORMAL134_AND_THREE_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE30_FORMAL136_AND_FOUR_CROSS_RELEASES_VERIFIED", 1),
    ("WAIT_FOR_REAL_WAVE29_FORMAL134_AND_RELEASE", "WAIT_FOR_REAL_WAVE30_FORMAL136_AND_RELEASE", 1),
    ('and C.clock(stage["predecessors"]["formal_at"]) <= opens <= now < closes,',
     'and C.clock(stage["predecessors"]["formal_at"]) <= opens <= now < closes\n'
     '         and (closes - opens).total_seconds() <= 600,', 1),
)
for _old, _new, _count in _changes:
    _code = _replace(_code, _old, _new, _count)
exec(compile(_code, str(_PRIOR), "exec"), globals())
