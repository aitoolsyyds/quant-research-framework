"""Retarget the accepted Cross080 supervisor to the exact original seventh segment."""
from pathlib import Path as _Path
import sys as _sys

_sys.path.insert(0, str(_Path(__file__).resolve().parent))
from donor import bind, source


_code = source("managed.py", "922ad0803bef5bd582b2013e9e1f75271fc26bc3260abad4209b4999c0fc5717", "_code")
_code = bind(_code, (
    ("080_088", "096_104", 4),
    ("7b168b08b522a09d971ebebc5f3407bf7205a65e46569cd6f1abf75ea379cf7f",
     "7253b3789e8c2ca81b158d6ac94b7ba337d05b4c799b3dbfa72af076f69d4ba4", 1),
    ("3c642dd0247e2f28f5ea37cebe912ac2aa2c7c20599da528fd05dd33e017ac7f",
     "e198ca6da64399f3bc14a84b19aa740e738d920afa9d3a8f7d11f81044a6e321", 1),
    ('job = queue["jobs"][5]', 'job = queue["jobs"][6]', 1),
    ("[80, 88]", "[96, 104]", 2),
    ('"2017-04-28", "2017-05-19"', '"2017-05-22", "2017-06-13"', 1),
    ("15652", "15392", 7),
    ("15392, 21", "15392, 18", 2),
    ("[96, 104], 21,", "[96, 104], 18,", 1),
    ('partial["independent_samples"] == 21', 'partial["independent_samples"] == 18', 1),
    ('"fixed_HELD_samples": 21', '"fixed_HELD_samples": 18', 2),
    ('[prefix, middle, previous_job, fourth_job, fifth_job, job]',
     '[prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, job]', 1),
    ('"048_056", "064_072", SEGMENT]', '"048_056", "064_072", "080_088", SEGMENT]', 1),
    ('len(result["validated_groups"]) == 6', 'len(result["validated_groups"]) == 7', 1),
    ('    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)',
     '    retained_sixth = slot["prior_cross26"]["sixth_segment"]["completion"]\n'
     '    sixth_job = M.actual_job(orig, queue, queue["jobs"][5], retained_sixth, P.SIXTH_OWNER)\n'
     '    home = P.FUTURE_OWNER\n    job = M.bind_owner(frozen, home)', 1),
    ("wave31_priority_predecessors", "wave32_priority_predecessors", 2),
    ("ORIGINAL_WAVE31_FORMAL138_AND_FIVE_CROSS_RELEASES_VERIFIED", "ORIGINAL_WAVE32_FORMAL140_AND_SIX_CROSS_RELEASES_VERIFIED", 1),
    ("WAIT_FOR_REAL_WAVE31_FORMAL138_AND_RELEASE", "WAIT_FOR_REAL_WAVE32_FORMAL140_AND_RELEASE", 1),
))
exec(compile(_code, __file__, "exec"), globals())
