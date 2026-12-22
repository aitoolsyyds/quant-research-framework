"""Prepare or verify the next two PRICE265 requests, using frozen metadata only."""
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys

import launch

P, WORK = launch.prior, launch.WORK
PREVIOUS = WORK.with_name("wave18_next_coverage")
PRECHECK = WORK / "FROZEN_PRECHECK.json"
PLAN = WORK / "SUPPLEMENTAL_SCOPE.json"
RESULT = WORK / "NATIVE_STAGING.json"
CANDIDATES = launch.CANDIDATES


def check_pin(ref):
    assert P.pin(Path(ref["path"])) == ref, ref["path"]


def owner_inventory():
    process = subprocess.run(
        ["rg", "--files", "--hidden", str(P.FACTOR), str(WORK.parent), "-g", "READY.json",
         "-g", "COMMIT.json", "-g", "CHECK_*.json", "-g", "READBACK.json", "-g", "PREFLIGHT.json",
         "-g", "BOUNDARY.json"], text=True, capture_output=True, check=True,
    )
    paths = {Path(line) for line in process.stdout.splitlines()}
    for path in paths:
        if path.is_relative_to(WORK):
            continue
        for native in CANDIDATES:
            assert not ({str(native), f"2010_03_{native}"} & set(path.parts)
                        or path.name == f"CHECK_{native}.json"), ("EXISTING_OTHER_OWNER", path)
    processes = subprocess.check_output(["ps", "-axww", "-o", "pid=,command="], text=True)
    matches = [line for line in processes.splitlines() if "recover.py " in line
               and any(f"2010_03_{native}" in line for native in CANDIDATES)]
    assert not matches, ("EXISTING_NATIVE_PROCESS", matches)
    return {"metadata_paths_screened": len(paths), "other_owner_matches": [], "native_process_matches": []}


def frozen_inputs():
    base = P.read(PREVIOUS / "MODERATOR_NEXT_TWO_FROZEN_PRECHECK.json")
    assert base["scope"] == P.SCOPE_ID
    for key in ("frozen_targets", "frozen_samples"):
        check_pin(base[key])

    item, context = launch.context()
    original, source, targets, _, _, wanted, binding, expected_phase = context
    full_path = P.GOAL / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json"
    frozen_row, = (row for row in P.read(full_path)["rows"] if row["scope_id"] == P.SCOPE_ID)
    jobs = launch.E.original.doc(frozen_row["year_scope"])["jobs"]
    assert frozen_row["keys"] == item["keys"] == source["component_keys"] == 2877496
    assert len(targets["targets"]) == 38
    progress = P.FACTOR / "技术265进度统计/技术265进度_当前.json"
    snapshot = P.read(progress)
    complete = {r["native"]: r for r in snapshot["computed_rows"] if r["year"] == P.YEAR}

    journal_path = PREVIOUS / "TRIALS.jsonl"
    journal_ref = P.pin(journal_path)
    old = P.read(PREVIOUS / "MODERATOR_NATIVE_STAGING.json")
    old_natives = [r["native"] for r in old["candidates"]]
    assert old_natives == [195267, 195523]
    journal = [json.loads(line) for line in journal_path.read_bytes().splitlines()]
    assert [r["event"] for r in journal[-2:]] == ["ALL_NATIVE_READBACKS_CONFIRMED", "LOCK_CLOSING"]
    assert journal[-2]["formal_credit_delta"] == 0
    readbacks = {}
    for native in old_natives:
        owner = PREVIOUS / f"2010_03_{native}"
        proof, = (r for r in journal if r.get("native") == native and r["event"] == "CANDIDATE_READBACK")
        readback_path = owner / "READBACK.json"
        assert proof["evidence"] == P.pin(readback_path)
        readback = P.read(readback_path)
        native_exit = owner / "native" / f"{native}_isolated_check" / "check.exit.json"
        checked = P.read(native_exit)
        assert checked["native_exit"] == 0 and checked["reason"] is None
        assert readback["record"]["keys"] == 79632 and readback["record"]["samples"] == 0
        assert readback["structure_differences"] == readback["numeric_differences"] == 0
        check_pin(readback["record"]["ready"])
        supplement_path = owner / "independent_arithmetic/SUMMARY.json"
        supplement = P.read(supplement_path)
        assert supplement["status"] == "PASS_INDEPENDENT_SUPPLEMENT"
        assert supplement["target_comparisons"] == 5292 and supplement["formal_credit_delta"] == 0
        check_pin(supplement["readback"])
        readbacks[native] = [proof["evidence"], P.pin(native_exit), P.pin(supplement_path)]
        complete[native] = {"keys": proof["keys"]}

    remaining = [n for n in sorted(map(int, targets["targets"])) if n not in complete]
    assert tuple(remaining[:len(CANDIDATES)]) == CANDIDATES
    assert len(complete.keys() & set(map(int, targets["targets"]))) == 15
    assert P.pin(journal_path) == journal_ref
    assert not any(r["key"][1] in {f"SHARADAR:{n}" for n in CANDIDATES} for r in wanted)

    for ref in [source["native_index"], *source["parts"], source["calendar"], source["qual_npz"], source["qual_index"]]:
        check_pin(ref)
    assert len(source["parts"]) == 12 and source["prepared_bytes"] == sum(r["bytes"] for r in source["parts"])
    index = launch.E.original.doc(source["native_index"])["observations"]
    selected = []
    for native in CANDIDATES:
        dates = targets["targets"][str(native)]
        job, = (r for r in jobs if r["native"] == native)
        assert dates == sorted(set(dates)) and len(dates) == 252 and dates[0] == "2010-01-04" and dates[-1] == "2010-12-31"
        assert job["observation_dates_sha256"] == launch.E.digest(dates)
        assert job["observations"] == 252 and job["component_keys"] == 79632
        windows = {row["path"]: row["part_sha256"] for row in index[str(native)]["windows"]
                   if row["day_start"] <= dates[-1]}
        assert windows == {ref["path"]: ref["sha256"] for ref in source["parts"]}
        selected.append({"native": native, "dates": len(dates), "first": dates[0], "last": dates[-1],
                         "keys": job["component_keys"], "blocks": 63, "original_frozen_samples": 0,
                         "target_dates_sha256": job["observation_dates_sha256"]})
    evidence = {"scope": P.SCOPE_ID, "frozen_targets": P.pin(original / "TARGETS.json"),
                "frozen_samples": P.pin(original / "PRESPECIFIED_READY.json"), "frozen_inventory": frozen_row["year_scope"],
                "original_producer_binding": binding, "original_expected_phase": expected_phase,
                "calendar": source["calendar"], "native_index": source["native_index"], "price_parts": source["parts"],
                "price_bytes": source["prepared_bytes"], "acceptance_snapshot": P.pin(progress),
                "wave18_journal": journal_ref, "wave18_native_and_supplement": {str(k): v for k, v in readbacks.items()},
                "complete_security_years_before_this_wave": 15, "remaining_security_years_before_this_wave": len(remaining),
                "bucket_keys_before_this_wave": sum(complete[n]["keys"] for n in map(int, targets["targets"]) if n in complete),
                "bucket_total_keys": frozen_row["keys"], "candidates": selected, "formal_credit": 0}
    return item, context, evidence


def candidate_manifest(native):
    manifest = launch.check_manifest(native)
    assert manifest["native"] == native and manifest["component_keys"] == 79632 and manifest["blocks"] == 63
    assert manifest["prespecified_keys"] == [] and len(manifest["price_parts"]) == 12
    assert manifest["compute_phases_at_most"] == 6
    return {"native": native, "owner": str(launch.configure(native)), "dates": len(manifest["target_days"]),
            "keys": manifest["component_keys"], "blocks": manifest["blocks"],
            "price_parts": len(manifest["price_parts"]), "original_frozen_samples": 0,
            "manifest": P.pin(launch.configure(native) / "PREFLIGHT.json"),
            "native_adapter_basis_passed": True, "formula_calls": 0}


def supplement(evidence, dates):
    prior_plan = P.read(PREVIOUS / "MODERATOR_PREREGISTERED_SUPPLEMENTAL_ARITHMETIC.json")
    for ref in (prior_plan["retained_reference_method"], *prior_plan["method_sources"]):
        check_pin(ref)
    assert prior_plan["calendar"] == evidence["calendar"]
    return {**prior_plan, "candidate_precheck": P.pin(PRECHECK),
            "natives": {str(n): {"target_dates": dates[str(n)], "structure_keys": 79632,
                               "original_frozen_numeric_samples": 0, "supplemental_independent_comparisons": 5292}
                        for n in CANDIDATES}}


def stage():
    item, context, evidence = frozen_inputs()
    screen = owner_inventory()
    assert not any(path.exists() for path in (PRECHECK, PLAN, RESULT))
    assert shutil.disk_usage(WORK).free >= (8 << 30) + len(CANDIDATES) * (256 << 20)
    for native in CANDIDATES:
        assert not launch.configure(native).exists()
        launch.duplicate_gate(native)
    official = launch.ledger()
    P.write(PRECHECK, evidence)
    P.write(PLAN, supplement(evidence, context[2]["targets"]))
    for native in CANDIDATES:
        launch.stage(native, item, context)
    records = [candidate_manifest(native) for native in CANDIDATES]
    P.write(RESULT, {"status": "STAGED_AND_NATIVE_NO_COMPUTE_PREFLIGHT_PASSED",
                     "staged_at_utc": datetime.now(timezone.utc).isoformat(), "frozen_precheck": P.pin(PRECHECK),
                     "supplemental": P.pin(PLAN), "official_at_staging": official,
                     "owner_scan": screen, "candidates": records, "formula_calls": 0,
                     "production_lock_opened": False, "production_started": False, "formal_credit": 0})


def verify():
    _, context, evidence = frozen_inputs()
    sealed = P.read(PRECHECK)
    # A newer coverage observation may include the same verified owners.
    assert {k: v for k, v in evidence.items() if k != "acceptance_snapshot"} == {
           k: v for k, v in sealed.items() if k != "acceptance_snapshot"}
    assert P.read(PLAN) == supplement(evidence, context[2]["targets"])
    owner_inventory()
    official = launch.ledger()
    receipt = P.read(RESULT)
    assert receipt["frozen_precheck"] == P.pin(PRECHECK) and receipt["supplemental"] == P.pin(PLAN)
    records = [candidate_manifest(native) for native in CANDIDATES]
    assert records == receipt["candidates"]
    print(json.dumps({"status": "PASS_ORIGINAL_NATIVE_ADAPTER_PREFLIGHT", "scope": P.SCOPE_ID,
                      "official_bucket_year_count": official["official_bucket_year_count"],
                      "staging": P.pin(RESULT), "candidates": records, "formula_calls": 0,
                      "production_lock_opened": False, "production_started": False, "formal_credit": 0}, indent=2))


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["stage"], ["verify"])
    {"stage": stage, "verify": verify}[sys.argv[1]]()
