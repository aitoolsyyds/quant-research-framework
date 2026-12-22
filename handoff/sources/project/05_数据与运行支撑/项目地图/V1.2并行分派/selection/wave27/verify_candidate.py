"""Exercise isolated native positive/negative controls plus unchanged historical replay."""
from copy import deepcopy
from csv import DictWriter
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from coverage import HERE, ROOT, SEL, digest, load, native_module, rc, require, stamp, write
from prospective import CONTROL, RESEARCH, SCHEMA, VERSIONS, acceptance, clock, shape_month


PERIOD = "202611"
A, B = "SHARADAR:900000001", "SHARADAR:900000002"
READY = "2026-12-02T14:32:00Z"
DECISION = "2026-12-02T14:35:00Z"
COHORT = "2026-11-30T21:00:00Z"


def fixture_payload(period=PERIOD):
    native = native_module()
    _, _, calendar, _, _ = native.load_source()
    end, cohort, dates = shape_month(calendar, period)
    universe = {"period": period, "session_date": end, "eligibility_as_of": stamp(cohort), "batch_complete": True,
                "securities": [{"security_id": s, "eligible": True, "listing_mic": "XNAS",
                                "identity_class": "common_stock", "eligibility_trace": "SYNTHETIC_CONTROL"} for s in (A,B)]}
    quotes = {"covered_session_dates": [*dates, end], "rows": [
        {"security_id": s, "trade_date": d, "state": "OBSERVED", "evidence_ref": "SYNTHETIC_CONTROL"}
        for s in (A,B) for d in [*dates, end]]}
    annual = {"dimension": "ARY", "point_in_time_coverage_through": stamp(cohort), "rows": [
        {"security_id": A, "state": "VERIFIED_PAIR", "same_native_class": True, "currency": "USD",
         "fiscal_years": [2024, 2025], "report_end_dates": ["2024-12-31", "2025-12-31"],
         "filing_available_at": ["2025-02-14T21:00:00Z", "2026-02-17T21:00:00Z"], "evidence_ref": "SYNTHETIC_CONTROL"},
        {"security_id": B, "state": "VERIFIED_EXCLUDED", "reason": "TEST_NO_CONSECUTIVE_FY",
         "evidence_ref": "SYNTHETIC_CONTROL"},
    ]}
    received = {"eligibility": "2026-12-01T13:04:20Z", "quotes": "2026-12-01T00:00:00Z",
                "annual_assets": "2026-12-02T14:25:00Z", "producer_receipt": READY}
    return {"input": {"eligibility": universe, "quotes": quotes, "annual_assets": annual},
            "real_clock": received, "claim_clock": received.copy(), "decision": DECISION, "signal": READY,
            "population_cutoff": stamp(cohort), "month": period, "scope": CONTROL,
            "factor_ids": list(VERSIONS), "source_attestation_clock": "2026-11-30T22:00:00Z",
            "score_set": {"Mom12m": {A: "0.5", B: "1"}, "AssetGrowth": {A: "1"}}}


def write_case(p, name, state):
    folder = p / name
    folder.mkdir(parents=True, exist_ok=True)

    def binding(path):
        return {"path": str(path.relative_to(p)), "sha256": digest(path)}

    def jsonfile(name, data):
        path = folder / f"{name}.json"
        path.write_text(json.dumps(data, sort_keys=True) + "\n", encoding="utf-8")
        return binding(path)

    year = state["month"]
    scope = state["scope"]
    factors = {}
    native = native_module()
    for name_factor in state["factor_ids"]:
        batch = f"prospective:control:{name_factor}:{year}"
        score_map = state["score_set"][name_factor]
        status = "COMPLETE_NONEMPTY" if score_map else "COMPLETE_EMPTY"
        row_header = {"period_id": year, "factor_id": name_factor,
                      "definition_version": VERSIONS[name_factor], "signal_available_at": state["signal"]}
        score_path = folder / f"{name_factor}.csv"
        with score_path.open("w", encoding="utf-8", newline="") as fh:
            writer = DictWriter(fh, fieldnames=native.SCORE_COLUMNS)
            writer.writeheader()
            for sec, value in score_map.items():
                writer.writerow({**row_header, "security_id": sec, "score": value})
        metadata = {**row_header, "batch_id": batch, "rows": len(score_map), "batch_status": status,
                    "eligible_denominator": 2, "eligible_without_valid_score": 2 - len(score_map),
                    "complete_batch": True}
        entry = {**{k: metadata[k] for k in ("batch_id", "rows", "period_id", "factor_id", "definition_version")},
                 "status": status}
        factors[name_factor] = {"entry": entry, "scores_ref": binding(score_path),
                                "metadata_ref": jsonfile(f"{name_factor}_metadata", metadata)}
    sources = {}
    for role in state["real_clock"]:
        receipt = {"scope": scope, "receipt_id": f"synthetic-fixture-{role}", "source_role": role,
                   "period": year, "published_at": state["source_attestation_clock"],
                   "received_at": state["real_clock"][role]}
        outer = {"claimed_project_received_at": state["claim_clock"][role]}
        if role == "producer_receipt":
            receipt["published_at"] = "2026-12-02T14:30:00Z"
            receipt["batch_refs"] = factors
        else:
            data_ref = jsonfile(role, state["input"][role])
            outer["data_ref"] = data_ref
            receipt.update(bound_artifact_sha256=data_ref["sha256"], covered_through=state["population_cutoff"])
        outer["receipt_ref"] = jsonfile(f"{role}_receipt", receipt)
        sources[role] = outer
    return jsonfile("package", {"schema": SCHEMA, "scope": scope, "period": year, "order_authorization": False,
                                "membership_cutoff_at": state["population_cutoff"], "decision_at": state["decision"],
                                "factors": factors, "sources": sources})


def rejected(fn, expected):
    try:
        fn()
    except ValueError as error:
        require(str(error) == expected, f"UNEXPECTED_REFUSAL:{str(error)}")
        return str(error)
    raise AssertionError(f"CONTROL_WAS_ACCEPTED:{expected}")


def run_controls(fixture):
    baseline = fixture_payload()
    controls = {}
    good = write_case(fixture, "positive_prospectively_visible", baseline)
    positive = acceptance(fixture, good, DECISION, control=True)
    require(positive["status"] == "CONTROL_SCORE_PAIR_READBACK"
            and positive["factors"]["Mom12m"]["valid_score_count"] == 2
            and positive["factors"]["AssetGrowth"]["valid_score_count"] == 1
            and positive["analysis_target"] is None, "POSITIVE_CONTROL_SCOPE_OR_COVERAGE_DIFFERS")
    controls["control_cannot_be_real_research"] = rejected(lambda: acceptance(fixture, good, DECISION),
                                                           "PROSPECTIVE_SCOPE_MISMATCH")

    def test(name, mutate, reason):
        state = deepcopy(baseline)
        mutate(state)
        packet = write_case(fixture, name, state)
        controls[name] = rejected(lambda: acceptance(fixture, packet, state["decision"], control=True), reason)

    test("missing_evaluation_month_date",
         lambda s:s["input"]["quotes"]["covered_session_dates"].remove("2026-11-30"),
         "MISSING_REQUIRED_PRICE_SESSION")
    test("stale_anchor_deceptively_replaces_required_date",
         lambda s:s["input"]["quotes"]["covered_session_dates"].__setitem__(0, "2025-11-26"),
         "MISSING_REQUIRED_PRICE_SESSION")
    test("date_present_but_one_membership_row_absent",
         lambda s:s["input"]["quotes"]["rows"].pop(), "PRICE_COVERAGE_MISSING_MEMBER_DATE")
    test("unknown_member_added_under_known_ticker",
         lambda s:s["input"]["quotes"]["rows"][0].update(security_id="SHARADAR:990000001"), "BAD_OR_DUPLICATE_PRICE_KEY")
    test("missing_ary_member", lambda s:s["input"]["annual_assets"]["rows"].pop(), "ARY_COVERAGE_MISSING_MEMBER")
    test("annual_latest_possible_vintage_at_next_month",
         lambda s:s["input"]["annual_assets"]["rows"][0]["filing_available_at"].__setitem__(1, "2026-12-02T14:31:00Z"),
         "ARY_YEAR_OR_PIT_MISMATCH")
    test("producer_signal_forged_at_historical_boundary",
         lambda s:s.update(signal=stamp(clock(COHORT) + timedelta(seconds=1))), "SCORE_SIGNAL_BACKDATED_OR_FALSE_CLOCK")
    test("external_receipt_claim_rewritten_earlier",
         lambda s:s["claim_clock"].update(quotes="2026-11-30T21:00:01Z"), "CLAIMED_RECEIPT_CLOCK_DIFFERS")
    test("latest_actual_receipt_after_decision",
         lambda s:s.update(decision="2026-12-01T15:00:00Z"), "SOURCE_RECEIVED_AFTER_REQUESTED_DECISION")
    test("attested_complete_before_end",
         lambda s:s.update(source_attestation_clock="2026-11-30T20:58:00Z"),
         "SOURCE_ATTESTED_COMPLETE_BEFORE_MONTH_END")
    test("missing_factor", lambda s:s["factor_ids"].remove("AssetGrowth"), "REQUIRED_FACTOR_BATCH_MISSING")
    test("score_added_to_valid_annual_excluded_seat",
         lambda s:s["score_set"]["AssetGrowth"].update({B:"0.5"}), "SCORE_KEYS_DIFFER_FROM_FULL_COHORT_DISPOSITIONS")
    test("explicit_complete_price_snapshot_but_wrong_cohort",
         lambda s:s["input"]["eligibility"].update(session_date="2026-11-27"), "MISSING_OR_WRONG_ELIGIBILITY_SNAPSHOT")
    test("trying_to_replace_old_202512", lambda s:s.update(month="202512"), "PROSPECTIVE_CANNOT_REPLACE_FROZEN_PERIOD")
    return positive, controls


def check_old(native, previous):
    replay = native.build_candidates()
    receipts = load(SEL / "candidates/receipts.json")
    require([r for r, _ in replay] == receipts and len(replay) == 6, "ORIGINAL_RECEIPTS_CHANGED")
    for row, obj in replay:
        name = f"{row['factor_id']}-{row['period_id']}.json"
        require(obj == load(SEL / "candidates" / name), "ORIGINAL_02_TARGETS_CHANGED")
    require(all(digest(path) == original for path, original in previous.items()), "ORIGINAL_BOUND_FILES_CHANGED")
    return {"historical_score_rows": sum(x["valid_score_count"] for x in receipts), "historical_target_batches": len(replay),
            "exact_old_object_readback_and_primary_hashes": True}


def main():
    native = native_module()
    _, _, _, _, _ = native.load_source()
    before = {p: digest(p) for p in (native.CONTRACT, native.POLICY, native.EXPORT/"manifest.json", native.EXPORT/"input_bindings.json",
                                      SEL/"selection.py", *sorted((SEL/"candidates").glob("*.json")))}
    cli = rc([HERE/"prospective.py", "--admission-id", "202611-unapproved-real-archive",
              "--as-of", DECISION], ROOT, 2, "PROSPECTIVE_ADMISSION_NOT_REGISTERED")
    with TemporaryDirectory(dir=HERE, prefix="synthetic_controls_") as workspace:
        positive, tests = run_controls(Path(workspace))
    old = check_old(native, before)
    write("candidate_verification.json", {
        "isolated_candidate": "PASS", "real_202611_score_batches": 0, "formal_score_or_target_writes": 0,
        "positive_synthetic_control": positive, "negative_synthetic_controls": tests,
        "real_entry_cli_refusal": cli, "old_native_replay": old,
        "frozen_readbacks": [{"path": str(p), "sha256": s} for p, s in before.items()],
    })
    print(f"PASS: synthetic two-factor native readback, {len(tests)} control refusals, real 202611 admission rejected.")
    print(f"PASS: {old['historical_target_batches']} original target batches and {old['historical_score_rows']} real historical scores unchanged.")


if __name__ == "__main__":
    main()
