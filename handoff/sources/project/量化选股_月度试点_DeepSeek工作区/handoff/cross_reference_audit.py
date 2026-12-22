"""Read-only proof of the daily cross-sectional qualification geometry."""

from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.catalog import registry
from fiscal_independent_202503 import checked
from quant_pilot import pilot_inputs


GOAL = ROOT.parent / "因子研究与量化选股/Goal接手推进_2026-12-03"


def year_qa(year):
    if year <= 2022:
        acceptance = GOAL / f"cross26_2021_2023_input_queue_candidate_v1/years/{year}/ACCEPTED_INPUT.json"
        record = json.loads(acceptance.read_text())
        qa = json.loads(checked(record["input_qa"]).read_text())
        assert record["capsule"] == qa["capsule"]
    elif year == 2023:
        acceptance = GOAL / "cross26_2023_orphan_input_check_v1/ROOT_INPUT_ADOPTION.json"
        record = json.loads(acceptance.read_text())
        qa = json.loads(acceptance.with_name("INPUT_QA.json").read_text())
        assert record["result"]["capsule"] == qa["capsule"]
        assert qa["status"] == "ORPHAN_FULL_ARRAY_QA_PASSED_ORIGINAL_PREPARE_EXIT_UNKNOWN"
    else:
        name = "EXISTING2024_READBACK.json" if year == 2024 else "ROOT_INPUT2025_ACCEPTANCE.json"
        acceptance = GOAL / "cross26_2024_2025_input_bridge_candidate_v1" / name
        record = json.loads(acceptance.read_text())
        qa = json.loads(checked(record["input_qa"]).read_text())
        assert qa["status"] == "REAL_CROSS26_NS2_INPUT_BINDING_FULLARRAY_ROLE_QA_NOT_FACTOR_PASS"
        if "capsule" in record:
            assert record["capsule"] == qa["capsule"]
    assert qa["keys"] == 0 and not qa["effects"]
    return acceptance, qa


def month_roster(period):
    folder = ROOT / "runs" / f"pilot6-{period}-delayed-v1"
    receipt = json.loads((folder / "receipt.json").read_text())
    raw = folder / "raw_factors.csv"
    assert hash_file(raw) == receipt["values_sha256"]
    with raw.open(newline="") as stream:
        native = sorted({int(r["security_id"].split(":")[1]) for r in csv.DictReader(stream)})
    assert len(native) == 400
    return native, receipt["values_sha256"]


def load_native_array(pin, index_pin, cache):
    if pin["sha256"] not in cache:
        idx = json.loads(checked(index_pin).read_text())
        with np.load(checked(pin), allow_pickle=False) as tape:
            data = {key: tape[key].copy() for key in ("native", "date", "state", "reason")}
        assert idx["state_codes"] == {"ELIGIBLE": 1, "EXCLUDED": 0, "UNKNOWN": 2}
        cache[pin["sha256"]] = idx, data
    return cache[pin["sha256"]]


def inspect_year(year, calendar, archive, native_cache, unknown_natives):
    accepted, qa = year_qa(year)
    capsule = json.loads(checked(qa["capsule"]).read_text())
    pins = capsule["model"]
    cal = {row["period_id"]: row for row in json.loads(checked(pins["calendar"]).read_text())["calendar"]}
    proofs = json.loads(checked(pins["node_proofs"]).read_text())
    assert proofs["actual_available_at"] is proofs["actual_published_at"] is None
    nodes = {p["period"]: p for p in proofs["nodes"]}
    with np.load(checked(pins["reference_mask"]), allow_pickle=False) as ref:
        native = ref["native"].copy()
        reference = dict(zip(ref["dates"].tolist(), ref["state"].copy(), strict=True))
    with np.load(checked(pins["output_mask"]), allow_pickle=False) as target:
        assert np.array_equal(native, target["native"])
        memberships = {obs: (decision, state) for obs, decision, state in zip(
            target["observations"].tolist(), target["date"].tolist(), target["state"].copy(), strict=True)}
    assert set(nodes) == set(reference)
    assert len(native) == len(set(native.tolist())) == 21052
    by_native = {int(n): i for i, n in enumerate(native)}
    months = {f"{year}{m:02d}": month_roster(f"{year}{m:02d}") for m in range(1, 13)}
    sessions = [day.isoformat() for day in archive if day.year == year]
    assert set(memberships) == set(sessions)
    rows, counts, reasons = [], Counter(), Counter()
    for day in sessions:
        proof = nodes[day]
        idx, source = load_native_array(proof["source_array"], proof["source_index"], native_cache)
        row = proof["row"]
        primary = reference[day]
        assert (str(source["date"][row]) == day and np.array_equal(native, source["native"])
                and np.array_equal(source["state"][row], primary))
        ready = datetime.fromisoformat(cal[day]["input_ready_at"])
        assert ready == archive[date.fromisoformat(day)]
        assert datetime.fromisoformat(proof["known_at"]) <= ready
        assert datetime.fromisoformat(proof["asof_at"]) == calendar[date.fromisoformat(day)][1]
        assert proof["complete"]
        less, eligible, unknown = [int((primary == code).sum()) for code in (0, 1, 2)]
        assert less + eligible + unknown == len(native)
        why = {value: label for label, value in idx["reason_codes_by_decision_date"][day].items()}
        reason_counts = Counter(why[int(code)] for code in source["reason"][row][primary == 2])
        for code in np.unique(source["reason"][row][primary == 2]):
            unknown_natives[why[int(code)]].update(native[(primary == 2) & (source["reason"][row] == code)].tolist())
        reasons.update(reason_counts)
        decision, qualified_axis = memberships[day]
        assert calendar[date.fromisoformat(decision)][1] == ready
        month = day[:7].replace("-", "")
        cohort, roster_hash = months[month]
        stock_states = Counter(int(qualified_axis[by_native[n]]) if n in by_native else -1 for n in cohort)
        counts["target_keys"] += sum(stock_states.values())
        counts["output_eligible"] += stock_states[1]
        counts["output_excluded"] += stock_states[0]
        counts["output_unknown"] += stock_states[2]
        counts["target_outside_native_axis"] += stock_states[-1]
        counts["eligible_outputs_with_unresolved_reference"] += stock_states[1] if unknown else 0
        counts["days_with_unresolved_reference"] += bool(unknown)
        rows.append({"observation": day, "decision": decision, "archive_signal_at": ready.isoformat(),
                     "prepared_scope_clock": (ready + timedelta(seconds=1)).isoformat(),
                     "reference_unknown": unknown, "reference_eligible": eligible, "reference_excluded": less,
                     "unknown_reasons": dict(reason_counts),
                     "target_eligible": stock_states[1], "target_unknown": stock_states[2],
                     "target_excluded": stock_states[0], "target_outside_native_axis": stock_states[-1],
                     "roster_sha256": roster_hash, "reference_locator": proof["locator"]})
    return {"acceptance": {"path": str(accepted), "sha256": hash_file(accepted)}, "input_capsule": qa["capsule"],
            "reference_mask": pins["reference_mask"], "counts": dict(counts), "unknown_reasons": dict(reasons),
            "days": rows}


def run():
    raw_calendar = pilot_inputs.calendar()
    calendar = {date.fromisoformat(str(k)): v for k, v in raw_calendar.items()}
    sessions = sorted(calendar)
    archive = pilot_inputs.delivery_index(sessions, calendar)
    totals, reasons = Counter(), Counter()
    cache = {}
    unknown_natives = defaultdict(set)
    rules = {sid: r for sid, r in registry() if r["family"] == "DYNAMIC34"}
    years = {}
    for year in range(2021, 2026):
        output = inspect_year(year, calendar, archive, cache, unknown_natives)
        years[str(year)] = output
        totals.update(output["counts"])
        reasons.update(output["unknown_reasons"])
    assert totals["target_keys"] == 502000 and len(rules) == 34
    result = {"status": "EXACT_QUALIFICATION_GEOMETRY_ONLY", "reference_uses_033_bar_date_pool": True,
              "reference_unknown_is_market_rank_blocker": True,
              "actual_historical_qualification_publication_verified": False, "computed_values": 0,
              "totals": dict(totals), "unknown_reasons": dict(reasons),
              "unknown_distinct_natives": {reason: len(ids) for reason, ids in unknown_natives.items()},
              "years": years}
    out = ROOT / "handoff/横截面逐日参考资格对账.json"
    with NamedTemporaryFile(mode="w", dir=out.parent, delete=False) as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    Path(stream.name).replace(out)
    assert json.loads(out.read_text())["totals"] == dict(totals)
    print({"totals": dict(totals), "unknown_reasons": dict(reasons)})


if __name__ == "__main__":
    run()
