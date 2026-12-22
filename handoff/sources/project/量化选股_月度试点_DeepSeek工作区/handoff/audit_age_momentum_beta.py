"""Read prior checked FirmAgeMom and BetaTailRisk on the current cohort."""
from collections import Counter
from datetime import timedelta
import gzip
import json
import math
from pathlib import Path

from audit_first_fiscal_reuse import to_time
from calculation527.catalog import registry
from firmage_cohort import BASE, ROOT, checked, hash_file, rosters


def age_momentum(stocks, version):
    root = BASE.parent / "fam_final_state_context_v2"
    receipt = json.loads((root / "CHECK.json").read_text())
    assert receipt["status"] == "CANONICAL_FULL_KEY_STATE_CLOCK_METADATA_EXPECTATION_MATCH"
    assert receipt["finite_arithmetic_cases"] == 0
    result = {}
    with gzip.open(checked(receipt["output"]), "rt") as stream:
        for r in map(json.loads, stream):
            native, period = r["native"], int(r["month"].replace("-", ""))
            if period not in stocks.get(native, {}):
                continue
            key = (native, period)
            assert key not in result and r["project_version"] == version
            assert r["state"] in ("HELD", "SOURCE_NULL") and r["value"] is None
            assert to_time(r["signal_available_at"]) == stocks[native][period] + timedelta(seconds=1)
            result[key] = (r["state"], r["reason"])
    return {"prior_matches": len(result), "absent_from_old_axis": 24000 - len(result),
            "states": dict(Counter(s for s, _ in result.values())),
            "reasons": dict(Counter(r for _, r in result.values())),
            "proof": receipt["output"], "only_state_evidence": True}


def beta_tail(stocks, version):
    path = BASE.parent / "beta_root_collection/FINAL_ROOT_ACCEPTANCE.json"
    receipt = json.loads(path.read_text())
    assert len(receipt["components"]) == 65 and receipt["project_version"] == version
    result = {}
    for component in receipt["components"]:
        check = json.loads(checked(component["receipt"]).read_text())
        assert check["complete"] and check["observed"]["counts"]["numeric"]["differences"] == 0
        p = checked(component["manifest"])
        m = json.loads(p.read_text())
        for unit, meta in m["units"].items():
            period = int(unit[:7].replace("-", ""))
            if not 202101 <= period <= 202512:
                continue
            folder = p.parent / "units" / unit
            assert hash_file(folder / "COMMIT.json") == meta["commit_sha256"]
            payload = folder / "payload.json"
            data = checked(dict(path=str(payload), bytes=meta["payload_bytes"], sha256=meta["payload_sha256"]))
            for r in json.loads(data.read_text()):
                native = r["permaticker"]
                if period not in stocks.get(native, {}):
                    continue
                cutoff = stocks[native][period]
                assert r["source_id"] == receipt["source"] and r["definition_version"] == version
                key = (native, period)
                assert key not in result and 0 <= r["window_observed_rows"] <= 120
                assert r["actual_available_at"] is r["actual_published_at"] is None
                prior_cutoff = to_time(r["decision_at"])
                latest = to_time(r["latest_required_assumed_at"])
                current_terms = latest is not None and latest <= cutoff and prior_cutoff == cutoff + timedelta(seconds=1)
                if r["value"] is not None:
                    assert math.isfinite(r["value"]) and r["pairs"] >= 72
                result[key] = (r["status"], current_terms, r["value"] is not None)
    return {"prior_matches": len(result), "absent_from_old_axis": 24000 - len(result),
            "states": dict(Counter(state for state, _, _ in result.values())),
            "finite_at_compatible_modeled_clock": sum(compatible and finite for _, compatible, finite in result.values()),
            "records_with_late_or_unbound_clock": sum(not compatible for _, compatible, _ in result.values()),
            "proof_sha256": hash_file(path), "all_target_arithmetic_separately_verified": False}


if __name__ == "__main__":
    stocks, _, _, _ = rosters()
    frozen = dict(registry())
    fam, beta = ("OSAP:2026.10:FirmAgeMom", "OSAP:2026.10:BetaTailRisk")
    report = {fam: age_momentum(stocks, frozen[fam]["current_version"]),
              beta: beta_tail(stocks, frozen[beta]["current_version"])}
    path = ROOT / "handoff/年龄动量与尾部Beta目标池旧证据.json"
    staged = path.with_suffix(".tmp")
    payload = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    staged.write_text(payload)
    staged.replace(path)
    print(payload)
