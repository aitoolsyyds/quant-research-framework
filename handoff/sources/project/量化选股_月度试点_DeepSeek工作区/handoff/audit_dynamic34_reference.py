"""Reconcile the dynamic definitions that require a qualified reference pool."""

from collections import Counter
from datetime import datetime, timedelta
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster
from cross_reference_audit import GOAL, month_roster
from candle_full_dispatch import atomic_json
from fiscal_independent_202503 import checked
from dynamic_monthly_qualification import MonthlyQualification


HANDOFF = ROOT / "handoff"
RUNS = ROOT / "runs"
INDEX = HANDOFF / "527全量组件与复用索引.json"
AXES = HANDOFF / "余下158项日频范围与种子.json"
CROSS = HANDOFF / "横截面逐日参考资格对账.json"
DAILY = RUNS / "dynamic6-daily-progress.json"
MONTHLY_ACCEPTANCES = {
    "MomRev": GOAL / "momrev_final_state_execution_v1/ROOT_ACCEPTANCE.json",
    "MomVol": GOAL / "momvol_final_state_finish_v2/ROOT_FINAL_STATE_ACCEPTANCE.json",
}
RESOLUTION = {
    "HELD_FULL_REFERENCE": "Resolve every unknown reference qualification at each required rank date and prove the historical clock.",
    "HELD_OUTPUT_QUALIFICATION": "Obtain exact native output eligibility at the frozen decision time.",
    "HELD_OWN_SOURCE_OR_CLOCK": "Obtain matching own-state evidence at the exact target key and clock; complete reference qualification also required.",
    "SOURCE_NULL_OUTPUT_EXCLUDED": "Current frozen output eligibility excludes this security.",
    "SOURCE_NULL_OWN_INPUT": "Existing independently accepted own-input exclusion or domain-null at the modeled cutoff.",
}


def load(path):
    return json.loads(path.read_bytes())


def pin(path):
    return {"path": str(path), "sha256": hash_file(path)}


def cross_rows(stream, definitions, plan):
    geo = load(CROSS)
    assert geo["totals"]["days_with_unresolved_reference"] == 1255
    assert geo["reference_uses_033_bar_date_pool"] and geo["reference_unknown_is_market_rank_blocker"]
    totals, source_pins = Counter(), {}
    for year, year_rows in geo["years"].items():
        accepted = checked(year_rows["input_capsule"])
        capsule = load(accepted)
        masks = capsule["model"]
        ref_file = checked(masks["reference_mask"])
        out_file = checked(masks["output_mask"])
        assert year_rows["reference_mask"] == masks["reference_mask"]
        with np.load(ref_file, allow_pickle=False) as ref, np.load(out_file, allow_pickle=False) as output:
            native = ref["native"]
            assert np.array_equal(native, output["native"]) and len(set(native.tolist())) == 21052
            ref_dims = dict(zip(ref["dates"].tolist(), ref["state"], strict=True))
            output_dims = dict(zip(output["observations"].tolist(), zip(output["date"].tolist(), output["state"], strict=True), strict=True))
            index = {int(n): i for i, n in enumerate(native)}
            assert set(output_dims) == {r["observation"] for r in year_rows["days"]}
            for row in year_rows["days"]:
                day = row["observation"]
                market = ref_dims[day]
                assert (market == 2).sum() == row["reference_unknown"] > 0
                assert (market == 1).sum() == row["reference_eligible"]
                assert sum(row["unknown_reasons"].values()) == row["reference_unknown"]
                decision, mask = output_dims[day]
                assert decision == row["decision"]
                archive = datetime.fromisoformat(row["archive_signal_at"])
                asof = datetime.fromisoformat(row["prepared_scope_clock"])
                assert asof - archive == timedelta(seconds=1)
                month = day[:7].replace("-", "")
                roster, digest, prior, published = daily_price_roster(month)
                assert digest == plan["months"][month]["roster_sha256"] and published <= archive
                states = {}
                for n in roster:
                    qual = int(mask[index[n]]) if n in index else 2
                    state = {0: "SOURCE_NULL_OUTPUT_EXCLUDED", 1: "HELD_FULL_REFERENCE", 2: "HELD_OUTPUT_QUALIFICATION"}[qual]
                    states.setdefault(state, []).append(n)
                assert sum(map(len, states.values())) == 400
                for state, ids in states.items():
                    totals[state] += len(ids) * len(definitions)
                stream.write(json.dumps({"period": day, "decision_date": decision, "asof": asof.isoformat(),
                                         "archive_asof": archive.isoformat(), "roster_period": prior, "roster_sha256": digest,
                                         "reference_unknown": row["reference_unknown"], "proof_locator": row["reference_locator"],
                                         "unknown_reasons": row["unknown_reasons"], "natives_by_state": states},
                                        ensure_ascii=False) + "\n")
        source_pins[year] = {"capsule": year_rows["input_capsule"], "reference": pin(ref_file), "output": pin(out_file)}
    assert totals.total() == 502000 * len(definitions)
    return totals, source_pins


def monthly_rows(stream, series, targets, version, qualification, acceptance=None):
    source = f"OSAP:2026.10:{series}"
    if acceptance is None:
        acceptance = MONTHLY_ACCEPTANCES[series]
    receipt = load(acceptance)
    old = checked(receipt["output"])
    found, states, reasons = set(), Counter(), Counter()
    with gzip.open(old, "rt", encoding="utf-8") as source_rows:
        for line_number, line in enumerate(source_rows, start=1):
            row = json.loads(line)
            period = str(row.get("period") or row["month"].replace("-", ""))
            native = row["native"]
            if period not in targets or native not in targets[period][0]:
                continue
            key = period, native
            assert key not in found and row["source_id"] == source
            found.add(key)
            wanted_time = targets[period][1] + timedelta(seconds=1)
            old_time = datetime.fromisoformat(row["signal_available_at"])
            definition_pin = row.get("definition_project_version") or row.get("input_project_version") or row["project_version"]
            assert definition_pin == version
            old_state = row["state"]
            assert old_state in {"HELD", "SOURCE_NULL"} and row.get("raw") is None and row.get("value") is None
            reason = row["reason"]
            compatible = old_time == wanted_time
            if compatible and old_state == "SOURCE_NULL":
                state = "SOURCE_NULL_OWN_INPUT"
            elif compatible and reason == "INCOMPLETE_FULL_REFERENCE_QUALIFICATION":
                state = "HELD_FULL_REFERENCE"
            else:
                state = "HELD_OWN_SOURCE_OR_CLOCK"
            states[state] += 1
            reasons[reason] += 1
            stream.write(json.dumps({"source_id": source, "period": period, "native": native, "state": state,
                                     "previous_state": old_state, "previous_reason": reason, "prior_clock": old_time.isoformat(),
                                     "asof": wanted_time.isoformat(), "archive_asof": targets[period][1].isoformat(),
                                     "prior_project_version": row["project_version"], "frozen_definition": version,
                                     "source_line": line_number}, ensure_ascii=False) + "\n")
    for month, (roster, t) in targets.items():
        for native in sorted(roster):
            if (month, native) not in found:
                own = qualification.resolve(month, native, t)
                state = ("SOURCE_NULL_OUTPUT_EXCLUDED" if own["qualification"] == 0 else "HELD_OWN_SOURCE_OR_CLOCK")
                states[state] += 1
                reasons["TARGET_NOT_IN_OLD_STATE_AXIS"] += 1
                stream.write(json.dumps({"source_id": source, "period": month, "native": native, "state": state,
                                         "previous_reason": "TARGET_NOT_IN_OLD_STATE_AXIS",
                                         "asof": (t + timedelta(seconds=1)).isoformat(), "archive_asof": t.isoformat(),
                                         "frozen_definition": version, "direct_qualification": own}, ensure_ascii=False) + "\n")
    assert states.total() == 24000
    return {"states": states, "prior_reason_counts": reasons, "old_rows_matched": len(found),
            "old_state_only": True, "acceptance": pin(acceptance), "old_output": pin(old)}


def main():
    daily = load(DAILY)
    assert len(daily["completed"]) == daily["expected_shards"] == 241
    assert sum(daily["states"].values()) == daily["target_keys"] == 3012000 and not daily["failures"]
    for name, digest in daily["completed"].items():
        directory = RUNS / name
        receipt = directory / "receipt.json"
        assert hash_file(receipt) == digest
        assert load(receipt)["raw_sha256"] == hash_file(directory / "raw.jsonl.gz")
    index = {e["source_id"]: e for e in load(INDEX)["components_and_reuse_axes"] if e["family"] == "DYNAMIC34"}
    cross = {sid: e["current_version"] for sid, e in index.items() if e["official_reuse_axis"] == "cross26"}
    assert len(index) == 34 and len(cross) == 26
    plan = load(AXES)
    targets = {}
    for month in sorted(plan["months"]):
        ids, roster_sha = month_roster(month)
        old = load(RUNS / f"pilot6-{month}-delayed-v1/receipt.json")
        assert old["values_sha256"] == roster_sha
        targets[month] = (set(ids), datetime.fromisoformat(old["cutoff"]))

    qualification = MonthlyQualification()
    with TemporaryDirectory(dir=HANDOFF, prefix=".dynamic34-") as temp:
        path = Path(temp)
        daily_path = path / "动态26项逐日资格待核.jsonl.gz"
        monthly_path = path / "MomRev与MomVol逐键状态.jsonl.gz"
        with gzip.open(daily_path, "wt", encoding="utf-8", compresslevel=3) as stream:
            cross_counts, proofs = cross_rows(stream, cross, plan)
        with gzip.open(monthly_path, "wt", encoding="utf-8", compresslevel=3) as stream:
            monthly = {series: monthly_rows(stream, series, targets, index[f"OSAP:2026.10:{series}"]["current_version"], qualification)
                       for series in MONTHLY_ACCEPTANCES}
        daily_path.replace(HANDOFF / daily_path.name)
        monthly_path.replace(HANDOFF / monthly_path.name)
    result = {
        "source_ids": sorted(index), "components": len(index), "daily6": {"states": daily["states"], "progress": pin(DAILY)},
        "cross26": {"definitions": cross, "states": cross_counts, "reference_geometry": pin(CROSS),
                    "source_pins": proofs, "artifact": pin(HANDOFF / daily_path.name),
                    "key_expansion": "For each date and state use listed native IDs and all 26 listed definitions, component raw."},
        "monthly": monthly, "monthly_qualification_pins": qualification.pins, "monthly_artifact": pin(HANDOFF / monthly_path.name), "remaining_keys_by_missing_requirement": RESOLUTION,
        "actual_historical_publication_verified": False,
        "coverage_keys": daily["target_keys"] + cross_counts.total() + sum(sum(v["states"].values()) for v in monthly.values()),
    }
    assert result["coverage_keys"] == 16112000
    out = HANDOFF / "动态34项Section总对账.json"
    atomic_json(out, result)
    assert load(out) == result
    print({"coverage_keys": result["coverage_keys"], "daily6": result["daily6"]["states"],
           "cross26": cross_counts, "monthly": {k: v["states"] for k, v in monthly.items()}}, flush=True)


if __name__ == "__main__":
    main()
