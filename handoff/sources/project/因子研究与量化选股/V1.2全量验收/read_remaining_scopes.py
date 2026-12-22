"""Read the deliverables still missing from the frozen V1.2 scope."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

from reconcile_historical_scope import FACTOR, HISTORY, LEDGER, PIPELINE, ROOT, require

REVIEW = ROOT / ("05_数据与运行支撑/项目地图/V1.2并行分派/selection/"
                 "frozen_scope_progress_reaudit_candidate/audit.py")
MONTH_INVENTORY = PIPELINE / "month61_autonomous_v1/inventory_v2.json"
TECH_SCOPE = HISTORY / "technical_full_history_scope_v1"
MARKET_SCOPE = HISTORY / "cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json"
YEARS = tuple(range(2010, 2026))
BUCKET_YEARS = {(bucket, year) for year in YEARS for bucket in range(64)}


def bucket_rollup(expected, accepted, field):
    require(set(expected) == BUCKET_YEARS and set(accepted) <= set(expected), f"{field} unexpected bucket/year")
    require(all(expected[key] == size for key, size in accepted.items()), f"{field} booked size differs")
    missing = expected.keys() - accepted.keys()
    return {
        "accepted_units": len(accepted), "remaining_units": len(missing),
        "accepted_keys": sum(accepted.values()), "remaining_keys": sum(expected[key] for key in missing),
        "missing": {str(year): [[bucket, expected[bucket, year]] for bucket in range(64) if (bucket, year) in missing]
                    for year in YEARS},
    }


def slots(rows, event, count_of):
    result = {}
    for row in rows:
        if row.get("event") != event:
            continue
        for slot in row["slots"]:
            _, bucket, year = slot.split(".")
            key = (int(bucket), int(year))
            require(key not in result, f"Duplicate posting {event} {slot}")
            result[key] = count_of(row, slot)
    return result


def read_remaining():
    definition = importlib.util.spec_from_file_location("_prior_formal_reaudit", REVIEW)
    review = importlib.util.module_from_spec(definition)
    definition.loader.exec_module(review)
    pins = {}

    def read(path, expected=None):
        require(path.resolve() == path and path.is_relative_to(ROOT), "Source must be a canonical project file")
        raw = path.read_bytes()
        pins[path] = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
        require(expected is None or pins[path] == expected, f"Pinned source drift: {path.name}")
        return raw

    def doc(path, expected=None):
        return json.loads(read(path, expected))

    def deref(pin):
        return doc(Path(pin["path"]), pin)

    read(REVIEW)
    progress, index = doc(LEDGER), doc(review.INDEX)
    entries = read(review.EVENTS)
    _, rows = review.official_axes(progress, index, entries)
    history = doc(FACTOR / "V1.2全量验收/historical_scope_current.json")
    require((history["definitions"], history["components"]) == (527, 578), "Frozen component identity drift")
    fiscal = progress["FISCAL162_formal_axis_current"]
    exact_periods = {f"{year}{month:02d}" for year in YEARS for month in range(1, 13)}
    period_done = set(fiscal["accepted_periods"])
    require(period_done <= exact_periods and len(exact_periods) == fiscal["planned_periods"], "Fiscal period drift")

    inv = doc(MONTH_INVENTORY)
    month_planned = {(r["bucket"], r["year"]): r["keys"] for r in inv["rows"]}
    month_done = {(r["bucket"], r["year"]): r["keys"] for r in inv["rows"] if r["official_receipts"]}
    archived = next(r for r in rows if r.get("event") == "MONTH61_FIVE_ARCHIVED_BUCKETYEARS_ACCEPTED_V1")
    for slot in archived["slots"]:
        _, bucket, year = slot.split(".")
        key = int(bucket), int(year)
        require(key not in month_done, f"Duplicate baseline archive {slot}")
        month_done[key] = month_planned[key]
    month_added = slots(rows, review.MONTH_EVENT, lambda r, _: r["evidence"]["formal_keys"])
    require(not month_done.keys() & month_added.keys(), "Monthly baseline and additional postings overlap")
    month_done.update(month_added)

    market = doc(MARKET_SCOPE)["rows"]
    common = {(r["bucket"], int(r["year"])): r["qualified_security_dates"] for r in market}
    output = {"month": bucket_rollup(month_planned, month_done, "month"),
              "fiscal": {
                  "accepted_units": len(period_done), "remaining_units": len(exact_periods - period_done),
                  "accepted_keys": fiscal["accepted_keys"], "remaining_keys": fiscal["planned_keys"] - fiscal["accepted_keys"],
                  "missing": sorted(exact_periods - period_done),
              }}
    for name, event, multiplier, field in (
        ("daily6", review.DAY_EVENT, 6, "OTHER39_daily6_formal_axis_current"),
        ("cross26", review.CROSS_EVENT, 26, "OTHER39_cross26_formal_state_axis_current"),
    ):
        output[name] = bucket_rollup({key: n * multiplier for key, n in common.items()},
                                     slots(rows, event, lambda r, _: r["keys"]), name)
        require(output[name]["accepted_keys"] + output[name]["remaining_keys"] == progress[field]["planned_keys"],
                f"{name} frozen total drift")
    month_summary = progress["MONTH61_formal_axis_current"]
    require(sum(month_planned.values()) == month_summary["total_keys"]
            and output["month"]["accepted_keys"] == month_summary["accepted_keys"]
            and output["month"]["accepted_units"] == month_summary["accepted_bucket_years"], "Monthly exact-key rollup drift")

    price = progress["PRICE77_fixed_seed_single_endpoint_current"]
    buckets = set(price["accepted_buckets"])
    require(buckets <= set(range(64)) and len(buckets) == len(price["accepted_buckets"]), "PRICE77 original buckets drift")
    output["price77_fixed_endpoint"] = {
        "endpoint": "2020-12-31", "accepted_units": len(buckets), "remaining_units": 64 - len(buckets),
        "accepted_keys": price["accepted_keys"], "remaining_keys": price["planned_keys"] - price["accepted_keys"],
        "missing": sorted(set(range(64)) - buckets),
    }

    scope = doc(TECH_SCOPE / "SCOPE_READY.json")
    tech = doc(review.TECH)
    snapshot = doc(Path(tech["snapshot"]))
    by_security_year = {}
    for record in snapshot["records"]:
        by_security_year.setdefault((record["year"], record["native"]), []).append(record)
    changes = {metric: {(r["year"], r["native"]): r for r in tech[metric]}
               for metric in ("computed_rows", "accepted_rows", "zero_sample_rows")}
    for metric, by_native in changes.items():
        require(len(by_native) == len(tech[metric]), f"Duplicate technical security/year: {metric}")
    computed = changes["computed_rows"]
    seen, status_counts, key_counts = set(), Counter(), Counter()
    detail = {}
    resumable = []
    for year in scope["years"]:
        record = deref(year["scope"])
        label = str(year["year"])
        require(str(record["year"]) == label and len(record["jobs"]) == year["native_years"], "TECH265 year pin drift")
        detail[label] = {}
        for row in record["jobs"]:
            key = label, row["native"]
            length = row["component_keys"]
            require(key not in seen and row["observations"] * 316 == length, "TECH265 frozen key or shape drift")
            seen.add(key)
            if key in changes["accepted_rows"]:
                state = "STRUCTURE_AND_NUMERIC_SAMPLES"
            elif key in changes["zero_sample_rows"]:
                state = "STRUCTURE_ONLY_ZERO_NUMERIC_SAMPLES"
            elif key in computed:
                state = "COMPUTED_AWAIT_ORIGINAL_B"
            else:
                state = "COMPLETE_A_MISSING"
                matches = [r for r in by_security_year.get(key, []) if r.get("target_keys") == length
                           and r.get("observation_dates_sha256") == row["observation_dates_sha256"]]
                if matches:
                    best = max(matches, key=lambda r: r["committed_keys"])
                    require(not best.get("complete_READY") and 0 <= best["committed_keys"] <= length,
                            f"TECH265 partial checkpoint drift {key}")
                    state = "PARTIAL_COMMITTED_CHECK_REUSE"
                    resumable.append({"year": label, "native": row["native"], "frozen_keys": length,
                                      "committed_keys_lower_bound": best["committed_keys"], "output": best["output"]})
            require(key not in computed or computed[key]["keys"] == length, f"TECH265 accepted extent drift {key}")
            status_counts[state] += 1
            key_counts[state] += length
            detail[label].setdefault(state, []).append([row["native"], length])
    require(len(seen) == scope["native_years"] == tech["denominator"]["security_years"]
            and sum(key_counts.values()) == scope["planned_keys"] == tech["denominator"]["keys"]
            and set(changes["accepted_rows"]) | set(changes["zero_sample_rows"]) <= set(computed) <= seen
            and not set(changes["accepted_rows"]) & set(changes["zero_sample_rows"]), "TECH265 frozen complete axis drift")
    require(len(resumable) == tech["partial_security_years"]
            and sum(r["committed_keys_lower_bound"] for r in resumable) == tech["partial_full316_committed_keys_lower_bound"],
            "TECH265 reuse candidates differ from original technical report")
    for axis, evidence in output.items():
        evidence["original_closure"] = next(row["closing_evidence"] for row in history["components_and_closing_evidence"]
                                            if row["axis"] == axis.split("_")[0])
    other_axes = {}
    original_axes = {row["axis"]: row["closing_evidence"] for row in history["components_and_closing_evidence"]}
    for key in sorted(original_axes.keys() - {axis.split("_")[0] for axis in output}):
        axis = history["axis_details"][key]
        current = progress[axis["official_field"]]
        other_axes[key] = {
            "status": axis["status"], "scope": current.get("scope", current.get("qualification_scope")),
            "accepted_keys_for_this_scope": current["accepted_keys"], "original_closure": original_axes[key],
            "reference_pool_unresolved": current.get("reference_pool_unresolved"),
            "full_reference_pool_confirmed": current.get("full_reference_pool_confirmed"),
        }
    require(all(sha256(path.read_bytes()).hexdigest() == pin["sha256"] for path, pin in pins.items()),
            "A source changed during the read. Retry with the latest formal postings.")
    return {"at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
            "status": "EXACT_FROZEN_MISSING_SCOPES_RECONCILED_TO_ORIGINAL_BOOKS",
            "definitions": 527, "components": 578, "axes": output, "other_scope_limits": other_axes,
            "technical265": {"units_by_status": dict(status_counts), "keys_by_status": dict(key_counts),
                             "by_year": detail, "partial_committed_keys_lower_bound": tech["partial_full316_committed_keys_lower_bound"],
                             "partial_reuse_candidates": sorted(resumable, key=lambda r: (r["year"], r["native"])),
                             "partial_reuse_validation": "Reopen original commits and wait evidence before resuming under its lease.",
                             "frozen_numeric_sample_count": tech["numeric_sample_total"]},
            "scope_columns": {"bucket_year_missing": ["bucket", "frozen_keys"], "technical": ["permanent_security_id", "frozen_keys"]},
            "sources": list(pins.values()), "new_calculation_or_formal_adoption": False}


if __name__ == "__main__":
    json.dump(read_remaining(), sys.stdout, ensure_ascii=False, separators=(",", ":"))
    sys.stdout.write("\n")
