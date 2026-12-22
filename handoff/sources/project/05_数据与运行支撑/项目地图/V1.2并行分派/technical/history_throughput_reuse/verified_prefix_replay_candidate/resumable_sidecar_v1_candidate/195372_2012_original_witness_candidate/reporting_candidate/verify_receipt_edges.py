"""Regression probes only on private report rows and sealed original metadata."""
from copy import deepcopy
from pathlib import Path
import json
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
sys.path[:0] = [str(HERE), str(ROOT / "因子研究与量化选股/技术265进度统计")]
import cold_195372 as m

home, = sorted(HERE.glob("report-verification-*/RESULT.json"))
source = json.loads(home.read_bytes())
report = json.loads((home.parent / "技术265进度_当前.json").read_bytes())
snapshot = json.loads(Path(report["snapshot"]).read_bytes())
template, = [r for r in snapshot["records"] if (r["native"], r["year"], r["group"]) == (m.NATIVE, m.YEAR, m.GROUP)]
key = m.NATIVE, m.YEAR
dates = template["observation_dates_sha256"]
attempt = HERE.parent / "attempt-001"
checks = {}
missing_attempt = Path(mkdtemp(prefix="absent-attempt-fixture-", dir=HERE))


def require_failure(name, known, op):
    try:
        op()
    except ValueError as ex:
        assert str(ex).startswith(known), (name,known,str(ex))
        checks[name] = str(ex)
    else:
        raise AssertionError(name)


unchanged = {key:[deepcopy(template)]}
before = deepcopy(unchanged)
assert m.apply_195372(unchanged, [{"untouched":True}], missing_attempt) == (None,[{"untouched":True}])
assert unchanged == before
checks["missing_final_keeps_calculation_and_original_inventory"] = True
row = deepcopy(template)
row["issues"] = [m.LEGACY_LOOKUP_MISSING]
mine = {"native":m.NATIVE,"year":m.YEAR,"output":row["output"],"reason":m.LEGACY_LOOKUP_MISSING}
protected = [mine | {"year":"2013"}, mine | {"output":"wrong owner"}, mine | {"reason":"non-matching issue"},
             mine | {"native":195180}]
receipt, remaining = m.apply_195372({key:[row]}, [mine,*protected], attempt)
assert remaining == protected and receipt["resolved_inventory_lookups"] == [mine] and not row["issues"]
assert row["complete_READY"] and row["complete_checked"] and row["samples"] == 0 and row["observation_dates_sha256"] == dates
checks["only_exact_legacy_missing_status_is_removed"] = True
row = deepcopy(template)
row["issues"] = ["unexpected original error"]
require_failure("unexpected_issue_kept", "195372 original frozen row not ready", lambda:m.apply_195372({key:[row]}, [], attempt))
assert row["issues"] == ["unexpected original error"]
row = deepcopy(template)
row["blocks"] = 62
require_failure("altered_block_scope_rejected", "195372 original frozen row not ready", lambda:m.apply_195372({key:[row]}, [], attempt))
with patch.object(m, "FINAL_SHA", "f"*64):
    require_failure("changed_final_hash_refused", "195372 exact final scope", lambda:m.apply_195372({key:[deepcopy(template)]}, [], attempt))
with patch.object(m, "AUTHORITY_SHA", "f"*64):
    require_failure("changed_prefix_attestation_refused", "195372 replay authority changed",
                    lambda:m.apply_195372({key:[deepcopy(template)]}, [], attempt))
assert source["formal_credit_delta"] == 0
print(json.dumps({"status":"PASS_195372_RECEIPT_EDGE_CASES_WITH_ORIGINAL_METADATA","checks":checks,"formal_credit":0},indent=2))
