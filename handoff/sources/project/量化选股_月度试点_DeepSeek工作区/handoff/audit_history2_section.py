"""Bind old History2 evidence to exact current target keys and both clocks."""

from collections import Counter, defaultdict
from datetime import timedelta
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_dynamic34_reference import HANDOFF, INDEX, RUNS, load, pin
from audit_first_fiscal_reuse import to_time
from audit_history2_overlap import ARCHIVE, TYPED, payload
from candle_full_dispatch import atomic_json
from cross_reference_audit import month_roster
from dynamic_monthly_qualification import MonthlyQualification
from firmage_cohort import checked
from quant_pilot.price265_workspace import load_module


def main():
    age = HANDOFF / "公司年龄与动量Section总对账.json"
    assert load(age)["coverage_keys"] == 48000
    parent = HANDOFF / "历史研发两项目标池旧证据.json"
    previous = load(parent)
    acceptance = ARCHIVE / "FINAL_ROOT_ACCEPTANCE.json"
    assert previous["prior_root_sha256"] == pin(acceptance)["sha256"]
    versions = load(acceptance)["versions"]
    definitions = {r["source_id"]: r["current_version"] for r in load(INDEX)["components_and_reuse_axes"]
                   if r["family"] == "HISTORY2"}
    assert definitions == {sid: data["base_project_version"] for sid, data in versions.items()} and len(definitions) == 2
    assert pin(TYPED)["sha256"] == "864a7514ce529842095eb5f9f5fcc2429046547f1b074e4559c19678c868284b"
    typed = load_module("_history2_cohort_wire", TYPED)
    eligibility = MonthlyQualification()
    states, evidence = defaultdict(Counter), {}
    with TemporaryDirectory(dir=HANDOFF, prefix=".history2-") as scratch:
        raw = Path(scratch) / "历史研发两项逐键时点对账.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            for month, proof in sorted(previous["months"].items()):
                roster, digest = month_roster(month)
                assert digest == proof["roster_sha256"]
                cutoff = to_time(load(RUNS / f"pilot6-{month}-delayed-v1/receipt.json")["cutoff"])
                assert cutoff == to_time(proof["cutoff"])
                assert load(checked(proof["prior_independent"]))["status"] == "CHECKED"
                targets = {(sid, f"SHARADAR:{n}") for sid in definitions for n in roster}
                found = set()
                for i, row in enumerate(payload(typed, proof["prior_rows"])):
                    sid, security = row["source_id"], row["security_id"]
                    key = sid, security
                    if key not in targets:
                        continue
                    assert key not in found and row["period_id"] == month
                    assert all(row[field] == expected for field, expected in versions[sid].items())
                    assert row["actual_available_at"] is row["actual_published_at"] is None
                    latest, signal = map(to_time, (row["latest_input_available_at"], row["signal_available_at"]))
                    assert latest == cutoff + timedelta(seconds=1) and signal > cutoff
                    status = "HELD_PRIOR_CLOCK_AFTER_CURRENT_CUTOFF"
                    states[sid][status] += 1
                    found.add(key)
                    stream.write(json.dumps({"source_id": sid, "security_id": security, "period": month,
                                             "component": "raw_value", "state": status, "value": None,
                                             "cutoff": cutoff.isoformat(), "prior_signal": signal.isoformat(),
                                             "prior_latest_input": latest.isoformat(), "prior_state": row["value_status"],
                                             "prior_reason": row["reason"], "source_index": i}, ensure_ascii=False) + "\n")
                for sid, security in sorted(targets - found):
                    lookup = eligibility.resolve(month, int(security.split(":")[1]), cutoff)
                    status = "HELD_NO_PRIOR_ROW_AT_CURRENT_CUTOFF"
                    states[sid][status] += 1
                    stream.write(json.dumps({"source_id": sid, "security_id": security, "period": month,
                                             "component": "raw_value", "state": status, "value": None,
                                             "cutoff": cutoff.isoformat(), "later_modeled_own_qualification": lookup},
                                            ensure_ascii=False) + "\n")
                evidence[month] = {"roster_sha256": digest, "old_rows": proof["prior_rows"],
                                   "old_independent_comparison": proof["prior_independent"], "matched": len(found),
                                   "missing_old_keys": len(targets - found)}
        raw.replace(HANDOFF / raw.name)
    result = {"source_ids": sorted(definitions), "coverage_keys": 48000, "states": states,
              "new_numeric_values": 0, "actual_historical_publication_verified": False,
              "artifact": pin(HANDOFF / raw.name), "prior_overlap": pin(parent), "prior_acceptance": pin(acceptance),
              "own_qualification_pins": eligibility.pins, "by_month": evidence,
              "requirements": {"prior_clock": "Prove the required point-in-time inputs and own eligibility at the current cutoff; do not reuse later values.",
                               "absent_row": "Bind the exact current target key, eligibility and source clock."}}
    assert len(evidence) == 60 and all(branch.total() == 24000 for branch in states.values())
    out = HANDOFF / "历史研发两项Section总对账.json"
    atomic_json(out, result)
    assert load(out) == result
    print({"coverage_keys": result["coverage_keys"], "states": states})


if __name__ == "__main__":
    main()
