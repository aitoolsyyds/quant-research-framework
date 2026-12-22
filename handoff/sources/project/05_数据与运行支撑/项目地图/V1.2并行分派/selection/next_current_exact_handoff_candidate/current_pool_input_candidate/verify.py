"""Read the original B/02/D consumers in an isolated monthly eligibility audit."""
from argparse import ArgumentParser
from collections import Counter
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
SEL = BASE.parent
PROJECT = HERE.parents[5]
AREA = PROJECT / "因子研究与量化选股"
RESEARCH = AREA / "研究推进_2026-12-01"
B = RESEARCH / "B_数据适配/adapter.py"
D = RESEARCH / "D_首批指标计算/calculator.py"
FREE = AREA / "研究数据/纳斯达克免费数据获取_2026-11-30"
WAVE27 = SEL / "wave27"
PREPARATION = "MEMBERSHIP_PREPARATION_202611.json"
PERIOD = "202611"
CASE_IDS = {"WMT": "SHARADAR:199233", "MSFT": "SHARADAR:198508"}

sys.path.insert(0, str(WAVE27))
import prospective as intake  # Existing prospective eligibility and receipt consumers.

NATIVE = intake.native_module()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def write(path, artifact):
    path.write_text(json.dumps(artifact, ensure_ascii=False, allow_nan=False, indent=2) + "\n")


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": NATIVE.file_sha(path)}


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def module(path, name):
    spec = spec_from_file_location(name, path)
    loaded = module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def rejection(expected, operation, *args):
    try:
        operation(*args)
    except ValueError as exc:
        require(str(exc) == expected, f"EXPECTED {expected}; GOT {exc}")
        return {"status": "REJECTED", "reason": str(exc)}
    raise ValueError(f"EXPECTED_REJECTION {expected}")


def historical(sessions, contract, cutoff, session):
    original = contract["inputs"]["eligibility"]
    path = Path(original["path"])
    table = BytesIO(NATIVE.checked_bytes(original))
    columns = [
        "score_month", "permaticker", "security_id", "eligible", "eligibility_unknown",
        "eligibility_reason", "eligibility_asof_utc", "last_month_session",
        "last_trade_session_inclusive", "label_availability_filters_membership",
        "venue_has_paired_history_events", "venue_evidence_basis",
    ]
    raw = pq.read_table(table, columns=columns, filters=[("score_month", "in", [202512, 202611])]).to_pandas()
    absent_now = int(raw.score_month.eq(int(PERIOD)).sum())
    require(absent_now == 0, "FROZEN_ELIGIBILITY_CHANGED")
    clean = module(B, "canonical_b_membership").clean_membership(raw, path)
    require(set(clean.score_month) == {202512}, "WRONG_HISTORICAL_SLICE")
    old_session, old_cutoff, _ = intake.shape_month(sessions, "202512")
    require(set(clean.last_month_session) == {old_session} and
            set(map(NATIVE.instant, clean.eligibility_asof_utc)) == {old_cutoff},
            "HISTORICAL_MEMBERSHIP_CLOCK_MISMATCH")
    historical_projection = {
        "period": "202512", "session_date": old_session, "eligibility_as_of": stamp(old_cutoff),
        "batch_complete": True, "securities": clean.loc[clean.eligible, ["security_id"]].to_dict("records"),
    }
    rejected = rejection("MISSING_OR_WRONG_ELIGIBILITY_SNAPSHOT", intake.bound_ids,
                         historical_projection, PERIOD, session, cutoff, NATIVE)
    counts = Counter(clean.eligibility_reason)
    return {"B_original": ref(B), "B_source": original, "B_rows": len(clean),
            "unique_202512_security_ids": int(clean.security_id.nunique()),
            "historical_session": old_session, "historical_cutoff": stamp(old_cutoff),
            "eligible_under_original_historical_policy": int(clean.eligible.sum()),
            "eligibility_unknown": int(clean.eligibility_unknown.sum()),
            "explicitly_noneligible": int((~clean.eligible & ~clean.eligibility_unknown).sum()),
            "original_policy_reasons": dict(sorted(counts.items())),
            "202611_rows_in_same_frozen_B_source": absent_now,
            "native_02_wrong_month": rejected}


def directories():
    receipts = {}
    originals = FREE / "bootstrap_manifest.jsonl"
    with originals.open() as stream:
        for line in stream:
            row = json.loads(line)
            filename = Path(row["path"]).name
            if row["status"] != "downloaded" or filename not in {"nasdaqlisted.txt", "otherlisted.txt"}:
                continue
            path = Path(row["path"])
            require(filename not in receipts and path.stat().st_size == row["bytes"], "DIRECTORY_METADATA_DRIFT")
            receipts[filename] = {
                "physical_path": str(path), "body_bytes_from_original_receipt": row["bytes"],
                "body_sha256_from_original_receipt": row["sha256"],
                "origin_HTTP_last_modified": stamp(parsedate_to_datetime(row["head_headers"]["Last-Modified"])),
                "project_received_at": stamp(NATIVE.instant(row["downloaded_at_utc"])),
                "raw_directory_body_opened": False,
            }
    quality = FREE / "derived/identity_quality.json"
    actual = read(quality)
    require(set(receipts) == {"nasdaqlisted.txt", "otherlisted.txt"}, "ORIGINAL_DIRECTORY_RECEIPT_MISSING")
    return {"directories": receipts, "bootstrap_manifest": ref(originals), "identity_quality": ref(quality),
            "quality_run_as_of": actual["as_of_utc"], "nasdaqlisted_footer": actual["directory_footer"],
            "nasdaqlisted_directory_rows": actual["directory_rows"],
            "exact_current_entity_candidates": actual["current_join_and_text_hint_counts"]["CURRENT_EXACT_TICKER_ENTITY_CANDIDATE"],
            "accepted_historical_membership_intervals": actual["accepted_historical_membership_intervals"],
            "warning": actual["warning"]}


def cases():
    prior_path = BASE / "run_002/RESULT.json"
    prior = read(prior_path)
    fiscal_path = BASE / "fy2026_pit_ary_candidate/run_001/RESULT.json"
    fiscal = read(fiscal_path)
    cases = []
    for symbol, identity in CASE_IDS.items():
        known = prior["current_01_and_02"]["actual_current_proofs"][symbol]
        snapshot = known["known_security_case_snapshot"]
        proof = json.loads(NATIVE.checked_bytes(snapshot))
        listing_id = f"{symbol}-LISTING-OBSERVED"
        entry = proof["evidence"]["LISTING"]
        require(entry["id"] == listing_id, "WRONG_CASE_LISTING_RECEIPT")
        listing = entry["data"]
        payload = listing["payload"]
        fiscal_row = fiscal["current_raw_factor_results"][symbol]
        require(known["permanent_security_id"] == fiscal_row["native_D_raw"]["security_id"] == identity
                and listing["ingested_at"] == listing["available_at"] == known["listing_actual_local_observation"]
                and payload["symbol"] == symbol, "CASE_EVIDENCE_CHANGED")
        require(fiscal_row["actual_current_02_score_published_at"] is None
                and fiscal_row["actual_current_02_received_at"] is None, "FISCAL_CASE_SCOPE_CHANGED")
        cases.append({
            "security_id": identity, "ticker": symbol, "eligible": None,
            "listing_mic": payload["exchange_mic"], "identity_class": payload["asset_class"],
            "eligibility_trace": {
                "kind": "LOCAL_CURRENT_LISTING_CASE_OBSERVATION",
                "id": listing_id, "source": snapshot, "publisher_time": listing["published_at"],
                "project_received_at": listing["ingested_at"],
                "coverage_from": payload["eligibility_case_from"], "coverage_through": payload["eligibility_case_through"],
                "confirmed_20261130_eligibility": None,
            },
            "isolated_fiscal_result": {"ref": ref(fiscal_path),
                                       "native_D_raw": fiscal_row["native_D_raw"]},
        })
    return cases, ref(prior_path), ref(fiscal_path)


def probe_receipts(root, preparation_ref, directory_evidence, rows, cutoff, model_clock):
    probes = {}

    def probe(label, version_at, received_at, claimed_at, tested_through, source, expected, clock_basis):
        trace = {
            "source_role": "eligibility", "period": PERIOD, "scope": intake.RESEARCH,
            "receipt_id": f"UNAUTHORIZED-NEGATIVE-PROBE:{label}",
            "published_at": version_at, "received_at": received_at, "covered_through": tested_through,
            "bound_artifact_sha256": preparation_ref["sha256"],
            "evidence": source, "clock_basis": clock_basis, "formal_receipt": False,
        }
        path = root / f"PROBE_{label}.json"
        write(path, trace)
        # Every role key is declared, but eligibility is evaluated first and must fail.
        # No candidate receipt binds other roles or reaches any later acceptance check.
        packet = {"period": PERIOD, "scope": intake.RESEARCH, "sources": {
            "eligibility": {"receipt_ref": ref(path), "data_ref": preparation_ref,
                            "claimed_project_received_at": claimed_at},
            **{key: None for key in sorted(intake.ROLES - {"eligibility"})},
        }}
        receipt = rejection(expected, intake.attach_sources, root, packet, model_clock, cutoff)
        probes[label] = {"input": ref(path), "claimed_received_at": claimed_at, "native_02": receipt}

    for filename, origin in directory_evidence["directories"].items():
        name = filename.removesuffix(".txt")
        version, received = origin["origin_HTTP_last_modified"], origin["project_received_at"]
        require(NATIVE.instant(version) < NATIVE.instant(received) < cutoff, "DIRECTORY_NOT_PRE_CUTOFF")
        probe(f"{name}_original_version", version, received, received, version, origin,
              "SOURCE_COVERED_THROUGH_WRONG_CUTOFF",
              "HTTP Last-Modified is a version timestamp used as the coverage probe; source cutoff attestation is absent.")
        probe(f"{name}_forced_cutoff", version, received, received, stamp(cutoff), origin,
              "SOURCE_ATTESTED_COMPLETE_BEFORE_MONTH_END",
              "Requested cutoff carries a deliberately invalid coverage claim; origin version and receipt clocks are unmodified.")

    for row in rows:
        origin = row["eligibility_trace"]
        received = origin["project_received_at"]
        require(NATIVE.instant(received) > model_clock and origin["publisher_time"] is None,
                "LOCAL_LISTING_OBSERVATION_CLOCK_CHANGED")
        label = row["ticker"]
        basis = "Actual creation and receipt of the local case observation; underlying publisher time is unproven."
        coverage = stamp(cutoff)
        probe(f"{label}_actual_late_receipt", received, received, received, coverage, origin,
              "SOURCE_RECEIVED_AFTER_REQUESTED_DECISION", basis)
        probe(f"{label}_backdated_claim", received, received, stamp(model_clock), coverage, origin,
              "CLAIMED_RECEIPT_CLOCK_DIFFERS", basis)
    return probes


def verify_preparation(path, expected_session, cutoff):
    prepared = read(path)
    return intake.bound_ids(prepared, PERIOD, expected_session, cutoff, NATIVE)


def verify(root):
    contract, bindings, sessions, batches, _ = NATIVE.load_source()
    current_session, cutoff, historical_price_dates = intake.shape_month(sessions, PERIOD)
    next_day, next_open, _ = next(entry for entry in sessions if entry[0] > current_session)
    model_clock = cutoff + timedelta(seconds=1)

    historical_evidence = historical(sessions, contract, cutoff, current_session)
    directory_evidence = directories()
    candidates, prior_ref, fiscal_ref = cases()

    previous_census_path = WAVE27 / "coverage.json"
    previous_census = read(previous_census_path)
    require(previous_census["market_close_utc"] == stamp(cutoff)
            and previous_census["legacy_rule_clock_utc"] == stamp(model_clock), "ORIGINAL_TIMING_DIFFERS")
    max_period = max(month for _, month in batches)
    require(max_period == "202512" and len(batches) == 384, "ORIGINAL_SCORE_SCOPE_CHANGED")

    prepare = {
        "schema": "V1.2.02.current_membership_preparation.v1",
        "period": PERIOD, "session_date": current_session, "eligibility_as_of": stamp(cutoff),
        "scope": intake.RESEARCH, "batch_complete": False, "order_authorization": False,
        "complete_membership_denominator": None, "securities": candidates,
        "actual_eligibility_source_receipt": None, "actual_decision_at": None,
    }
    prepare_path = root / PREPARATION
    write(prepare_path, prepare)
    reopen = subprocess.run(
        [sys.executable, "-B", str(Path(__file__).resolve()), "read-preparation", str(prepare_path)],
        cwd=PROJECT, capture_output=True, text=True, check=False, timeout=30)
    reason = {"status": "REJECTED", "reason": "MISSING_OR_WRONG_ELIGIBILITY_SNAPSHOT"}
    require(reopen.returncode == 2 and json.loads(reopen.stdout) == reason, "ORIGINAL_02_REOPEN_MUST_REFUSE")
    rejected_partial_rows = rejection(
        "STOCK_COHORT_CONTAINS_UNQUALIFIED_MEMBER", intake.bound_ids,
        {**prepare, "batch_complete": True}, PERIOD, current_session, cutoff, NATIVE)
    # Both raw fiscal feature payloads are real. Their eligibility remains unknown.
    native_d = module(D, "canonical_d_score")
    features = pd.DataFrame([{**row["isolated_fiscal_result"]["native_D_raw"], "eligible": row["eligible"],
                               "signal_available_at": row["isolated_fiscal_result"]["native_D_raw"]["D_model_clock"],
                               "latest_input_available_at": row["isolated_fiscal_result"]["native_D_raw"]["D_model_last_input_clock"]}
                              for row in candidates])
    rejection_d = rejection("explicit historical eligibility required", native_d.score_features, features)
    preparation_ref = ref(prepare_path)

    result = {
        "status": "REAL_CLOSE_CUTOFF_POOL_NOT_ESTABLISHED",
        "period": PERIOD, "actual_close": stamp(cutoff), "historical_model_clock_only": stamp(model_clock),
        "actual_prospective_decision_at": None, "needed_before_following_open": stamp(next_open),
        "next_trading_day": next_day, "calendar": bindings["calendar"],
        "frozen_origin_latest_month": max_period, "frozen_original_score_batches": len(batches),
        "real_pool_denominator": None, "same_cutoff_complete_eligible_member_count": None,
        "historical": historical_evidence, "true_same_date_directory_receipts": directory_evidence,
        "existing_vendor_metadata": previous_census["archive_receipt_and_index_ranges"],
        "two_research_securities": {"source_01": prior_ref, "source_fiscal": fiscal_ref,
                                    "preparation": preparation_ref, "native_02_persisted_reopen_exit": reopen.returncode,
                                    "native_02_persisted_reopen_output": reason,
                                    "native_02_falsely_marked_complete_with_unknown_members": rejected_partial_rows,
                                    "native_D_real_raw_feature_refusal": rejection_d},
        "source_time_probes": probe_receipts(root, preparation_ref, directory_evidence, candidates, cutoff, model_clock),
        "remaining_real_ingress_contract": {
            "eligibility": {
                "minimum": "One authorized cutoff membership freeze or received base plus complete changes through cutoff.",
                "required_fields": ["permanent venue-class security ID", "effective XNAS listing/start/last trading date",
                    "common-stock type and exclusions", "SIC 6798 REIT check", "explicit eligibility unknowns",
                    "closed coverage through last-session close", "immutable source/version and actual intake timestamps"],
                "needed_joins": ["stable security master", "continuous lifecycle and transfers", "complete class and SIC evidence"],
                "receiver": ref(WAVE27 / "prospective.py"),
                "native_B_use": "Read original v2 cohort structure after real deltas complete; independent denominator and exceptions summary.",
            },
            "quotes_after_pool": {"prior_factor_sessions": historical_price_dates, "separate_observation_session": current_session,
                                 "format": "each exact complete-pool ID × 13 sessions disposition; cutoff quote presence cannot define membership"},
            "annual_after_pool": "ARY issuer-class paired values or supported exclusion per member, with source and cutoff proof.",
            "producer": "actual post-cutoff score publication and project acquisition plus trust-bound approval; preserve model clock separately.",
        },
        "reused_existing_02_rejections": [ref(previous_census_path), ref(WAVE27 / "candidate_verification.json"), prior_ref],
        "authorized_pool_admission_created": False, "formal_score_rows": 0, "formal_target_rows": 0,
        "network_calls": 0, "full_raw_source_body_reads": 0, "formal_writes": 0,
        "processed_at_utc": stamp(datetime.now(timezone.utc)),
    }
    write(root / "RESULT.json", result)
    print(json.dumps({"status": result["status"], "result": ref(root / "RESULT.json")}, ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("audit", "read-preparation"))
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    path = args.path.resolve()
    require(path.is_relative_to(HERE) and path != HERE, "CANDIDATE_PATH_REQUIRED")
    if args.action == "audit":
        path.mkdir(exist_ok=False)
        verify(path)
        return
    _, _, sessions, _, _ = NATIVE.load_source()
    current_session, cutoff, _ = intake.shape_month(sessions, PERIOD)
    try:
        ids = verify_preparation(path, current_session, cutoff)
    except ValueError as exc:
        print(json.dumps({"status": "REJECTED", "reason": str(exc)}))
        raise SystemExit(2) from exc
    print(json.dumps({"status": "NATIVE_SHAPE_ONLY", "security_count": len(ids), "formal_admission": False}))


if __name__ == "__main__":
    main()
