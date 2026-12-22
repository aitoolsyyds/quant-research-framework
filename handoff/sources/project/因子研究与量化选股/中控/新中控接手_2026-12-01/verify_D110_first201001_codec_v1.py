from pathlib import Path
from fractions import Fraction
from collections import Counter
from datetime import datetime
import gzip, hashlib, importlib.util, json, sys

ROOT = Path.cwd()
NUM = ROOT / "因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
OUT = NUM / "D_财报162首201001月统一生产准备_v109/real_201001_v1"
READER = NUM / "C_财报列式共享依赖独立读取验收准备_v107/D107_schema_adapter_v1"

def checked(ref):
    b = Path(ref["path"]).read_bytes()
    assert len(b) == ref["bytes"] and hashlib.sha256(b).hexdigest() == ref["sha256"]
    return b

def key(row):
    return row["source_id"], row["security_id"], row["period_id"], row["signal_available_at"]

assert len(list(OUT.glob("bucket=*/commit.json"))) == 64, "FULL_MONTH_NOT_COMMITTED_YET"
reader_manifest = json.loads((READER / "delivery_manifest.json").read_text())
checked(reader_manifest["members"]["adapter.py"])
sys.path.insert(0, str(READER))
from adapter import Partition
schema = json.loads((NUM / "D_财报共享依赖列式存储校准_v107/schema.json").read_text())
ready = json.loads((NUM / "C_财报162首201001月独立预期_v109/EXPECTED_READY.json").read_text())
expected = {key(z): z for z in map(json.loads, gzip.decompress(checked(ready["expected_rows"])).splitlines())}
assert len(expected) == 2916
plan = json.loads((NUM / "D_财报162首201001月统一生产准备_v109/production_plan.json").read_text())
natives = {"SHARADAR:" + str(x).removeprefix("SHARADAR:") for x in plan["natives"]}
sources = set(plan["sources"])
wire = json.loads((NUM / "B_财报162输出单位边界_v43/unit_mapping.json").read_text())["sources"]
assert len(natives) == 2595 and len(sources) == 162
seen, compared = set(), set()
states, sample_states, diff_fields, diff_sources = Counter(), Counter(), Counter(), Counter()
examples = []
exact = tolerant = used_versions = 0

def difference(row_key, field, actual, wanted):
    diff_fields[field] += 1
    diff_sources[row_key[0]] += 1
    if len(examples) < 100:
        examples.append(dict(key=row_key, field=field, actual=actual, expected=wanted))

for bucket in range(64):
    cp = OUT / f"bucket={bucket:02d}/commit.json"
    commit = json.loads(cp.read_text())
    part = Partition(schema, {name: checked(ref) for name, ref in commit["files"].items()})
    local = set()
    for row in part.rows():
        k = key(row)
        assert k not in seen and row["security_id"] in natives and row["source_id"] in sources
        assert int(row["security_id"].split(":")[1]) % 64 == bucket
        assert row["period_id"] == "201001" and row["signal_available_at"] == plan["decision_at"]
        assert row["component_id"] == "raw_exact" and row["origin"] == "REAL"
        assert row["actual_available_at"] is None and row["actual_published_at"] is None
        seen.add(k); local.add(k); states[row["state"]] += 1
        w = wire[row["source_id"]]
        for field in ("source_version", "project_version", "parameters", "raw_kind"):
            if row[field] != w[field]: difference(k, field, row[field], w[field])
        if row["unit_basis"] != w["output_unit"]:
            difference(k, "unit_basis", row["unit_basis"], w["output_unit"])
        score = datetime.fromisoformat(row["signal_available_at"])
        if row["latest_input_available_at"] is not None:
            assert datetime.fromisoformat(row["latest_input_available_at"]) <= score
        for leaf in row["used"]:
            for field in ("native_assumed_available_at", "model_anchor_next_session_close"):
                if leaf.get(field) is not None: assert datetime.fromisoformat(leaf[field]) <= score
            for v in (leaf.get("source_ref") or {}).get("used_versions", []):
                used_versions += 1
                assert type(v["parquet_physical_ordinal"]) is int
                if row["state"] == "FINITE": assert v["decoded_native_id"] == row["security_id"]
        if row["state"] == "FINITE":
            actual = Fraction(row["raw_exact"])
            assert actual == Fraction(int(row["raw_numerator"]), int(row["raw_denominator"]))
            assert row["raw_value"] == row["raw_exact"]
        else:
            assert row["state"] in ("SOURCE_NULL", "HELD")
            assert row["raw_exact"] is row["raw_value"] is row["raw_numerator"] is row["raw_denominator"] is None
        if k in expected:
            e = expected[k]; compared.add(k); sample_states[e["state"]] += 1
            if row["state"] != e["state"]: difference(k, "state", row["state"], e["state"])
            elif e["state"] == "FINITE":
                wanted = Fraction(e["raw_exact"])
                if actual == wanted: exact += 1
                elif row["source_id"].split(":")[-1] in ("ocfq_saleq_std", "saleq_su") and abs(actual-wanted) <= Fraction(1,10**12)*(1+abs(wanted)):
                    tolerant += 1
                else: difference(k, "raw_exact", str(actual), str(wanted))
    wanted_keys = {(s,n,"201001",plan["decision_at"]) for s in sources for n in natives if int(n.split(":")[1])%64 == bucket}
    assert local == wanted_keys and len(local) == commit["keys"]
    part.release_cache()
    del part
assert len(seen) == 420390 and compared == set(expected)
result = dict(status="PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES" if not diff_fields else "DIFFERENCES_REQUIRE_REVIEW", keys=len(seen), sources=162, natives=2595, period="201001", states=states, independent_cases=len(compared), independent_states=sample_states, finite_exact_matches=exact, finite_tolerance_matches=tolerant, tolerance=dict(abs="1e-12",rel="1e-12",only_sqrt_statistics=True), used_version_occurrences_checked=used_versions, difference_count=sum(diff_fields.values()), difference_fields=diff_fields, difference_sources=diff_sources, examples=examples, all_keys_independent_arithmetic=False, strictPIT=False, effects=False)
(CTL / "D110首201001完整池独立算术与时序中控结果_v1.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print(json.dumps({k:v for k,v in result.items() if k!="examples"},ensure_ascii=False))
