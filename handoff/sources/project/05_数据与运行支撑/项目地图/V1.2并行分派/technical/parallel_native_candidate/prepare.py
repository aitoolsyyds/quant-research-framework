"""Use Wave19 ownership, manifest and supplemental bindings for the new pair."""

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import shutil

import launch


P, WORK = launch.prior, launch.WORK
PRECHECK = WORK / "FROZEN_PRECHECK.json"
PLAN = WORK / "SUPPLEMENTAL_SCOPE.json"
RESULT = WORK / "NATIVE_STAGING.json"
WAVE19 = WORK.with_name("wave19_next_coverage")

spec = spec_from_file_location("_wave19_prepared_manifest_checks", WAVE19 / "prepare.py")
original = module_from_spec(spec)
spec.loader.exec_module(original)
check_pin = original.check_pin
candidate_manifest = original.candidate_manifest


def frozen_metadata():
    item, context = launch.context()
    owner, source, targets, _, _, wanted, producer_binding, expected_phase = context
    expected = {int(k): tuple(v) for k, v in targets["targets"].items()}
    if not launch.CANDIDATES or any(n not in expected for n in launch.CANDIDATES):
        raise ValueError("PAIR_OUTSIDE_EXACT_FROZEN_TARGETS")
    catalog = P.read(P.GOAL / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json")
    row, = [row for row in catalog["rows"] if row["scope_id"] == P.SCOPE_ID]
    jobs = {row["native"]: row for row in launch.E.original.doc(row["year_scope"])["jobs"]}
    part_pins = {ref["path"]: ref["sha256"] for ref in source["parts"]}
    index = launch.E.original.doc(source["native_index"])["observations"]
    assert row["keys"] == item["keys"] == 2877496 and len(expected) == 38 and len(part_pins) == 12
    for reference in (*source["parts"], source["calendar"], source["qual_npz"], source["qual_index"]):
        check_pin(reference)
    for native in launch.CANDIDATES:
        days = expected[native]
        windows = {window["path"]: window["part_sha256"] for window in index[str(native)]["windows"]
                   if window["day_start"] <= days[-1]}
        assert len(days) == 252 and days == tuple(sorted(set(days))) and windows == part_pins
        assert jobs[native]["component_keys"] == 316 * len(days)
        assert jobs[native]["observation_dates_sha256"] == launch.E.digest(days)
        if any(sample["key"][1] == f"SHARADAR:{native}" for sample in wanted):
            raise ValueError("PAIR_USES_WAVE19_ZERO_ORIGINAL_SAMPLE_PATH_ONLY")
    metadata = dict(scope=P.SCOPE_ID, natives=list(launch.CANDIDATES), pair=P.pin(launch.PAIR),
                    targets=P.pin(owner / "TARGETS.json"), price_parts=source["parts"],
                    price_bytes=source["prepared_bytes"], calendar=source["calendar"],
                    producer_binding=producer_binding, expected_phase=expected_phase)
    return item, context, metadata


def stage():
    if any(path.exists() for path in (PRECHECK, PLAN, RESULT)):
        return verify()
    assert shutil.disk_usage(WORK).free >= (8 << 30) + 2 * (256 << 20)
    screen = original.owner_inventory()
    assert not any(launch.configure(n).exists() for n in launch.CANDIDATES), "PRESERVE_PRIOR_OWNER_ATTEMPT"
    item, context, metadata = frozen_metadata()
    P.write(PRECHECK, metadata)
    P.write(PLAN, original.supplement(metadata, context[2]["targets"]))
    for native in launch.CANDIDATES:
        launch.stage(native, item, context)
    P.write(RESULT, dict(status="STAGED_WITH_ORIGINAL_NATIVE_ADAPTER", pair=P.pin(launch.PAIR),
                         precheck=P.pin(PRECHECK), supplemental=P.pin(PLAN), owner_scan=screen,
                         candidates=[candidate_manifest(n) for n in launch.CANDIDATES], formula_calls=0))
    return verify()


def verify():
    _, context, metadata = frozen_metadata()
    assert P.read(PRECHECK) == metadata, "FROZEN_METADATA_DRIFT"
    assert P.read(PLAN) == original.supplement(metadata, context[2]["targets"]), "SUPPLEMENT_SCOPE_DRIFT"
    original.owner_inventory()
    receipt = P.read(RESULT)
    assert receipt["pair"] == P.pin(launch.PAIR) and receipt["precheck"] == P.pin(PRECHECK)
    assert receipt["supplemental"] == P.pin(PLAN)
    assert receipt["candidates"] == [candidate_manifest(n) for n in launch.CANDIDATES]
    return dict(staging=P.pin(RESULT), candidates=receipt["candidates"], supplemental=P.pin(PLAN))
