"""Replay current WMT/MSFT observations and separate raw features from a missing score batch."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
SELECT = HERE.parent
LANES = SELECT.parent
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
ANALYSIS = PROJECT / "因子研究与量化选股/研究推进_2026-12-01/D_首批指标计算"
VENDOR = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
APPLICABILITY = VENDOR.parent / "Sharadar研究适用性审查_2026-12-01"
COVERAGE = SELECT / "wave27/coverage.json"
W26 = SELECT / "wave26"
ORIGINAL_RESEARCH = LANES / "research/real_handoff.py"
POLICY = "US_XNAS_COMMON_REVIEW_V1"
NATIVES = {"WMT": 199233, "MSFT": 198508}
FACTORS = ("Mom12m", "AssetGrowth")
PERIOD = "202611"
sys.path[:0] = [str(PORTAL), str(SELECT)]
import selection
from domains.data_support import close_batches
from domains.opportunities import current_intake, store
from domains.user_config import managed_close


def ensure(ok, why):
    if not ok:
        raise ValueError(why)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def write(path, obj):
    with path.open("x") as stream:
        json.dump(obj, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    return pin(path)


def at(value):
    return datetime.fromisoformat(value)


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def invoke(args, *, cwd=PROJECT, code=0, reason=None):
    argv = [sys.executable, "-B", *map(str, args)]
    child = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=40)
    ensure(child.returncode == code and not child.stderr, (argv, child.returncode, child.stdout, child.stderr))
    result = json.loads(child.stdout)
    ensure(reason is None or result.get("reason") == reason, (argv, result, reason))
    return {"argv": argv, "exit": child.returncode, "output": result}


def observation(out):
    quote_state = out / "verified_copy_of_05"
    quote_state.mkdir()
    native_quotes = LOCAL / "data_support/quote_batches.sqlite3"
    evidence_db = LOCAL / "opportunities.sqlite3"
    actual = {p: pin(p) for p in (native_quotes, evidence_db, ORIGINAL_RESEARCH, managed_close.REGISTRY,
                                  close_batches.AUTHORITY, SELECT / "selection.py")}
    copied = quote_state / native_quotes.name
    ensure(not Path(str(native_quotes)+"-wal").exists(), "SOURCE_HAS_UNCHECKED_WAL")
    shutil.copyfile(native_quotes, copied)
    ensure(pin(copied)["sha256"] == actual[native_quotes]["sha256"], "SOURCE_COPY_MOVED")
    public = read(W26 / "public_readback.json")
    captures = read(W26 / "public_capture.json")
    natural_documents = {}
    for capture, file in (("wmt_results", "wmt_results.html"), ("wmt_listing", "wmt_listing.html")):
        local = pin(W26 / "public" / file)
        record = captures[capture]
        ensure(local["sha256"] == record["response_sha256"] and local["bytes"] == record["bytes"],
               "WMT_PUBLISHER_RESPONSE_BYTES_DO_NOT_MATCH_RECEIPT")
        natural_documents[capture] = {"artifact": local, "project_received_at": record["received_at"],
                                      "request_started_at": record["started_at"], "received_url": record["effective_url"]}
    native_audit = invoke(["-m", "domains.opportunities.managed_open_evidence", "audit"], cwd=PORTAL)
    records = native_audit["output"]["current_display_only"]
    ensure(len(records) == 4 and native_audit["output"]["current_qualification_status"] ==
           "01_OPEN_NO_QUALIFIED_NATIVE_01_DECISION", "CURRENT_NATIVE_CARD_DISPLAY_CHANGED")
    first, = {row["portal_imported_at"] for row in records}
    cut, = {row["decision_as_of"] for row in records}
    prior_import = store.read_opportunities(evidence_db, scope="current", as_of=cut,
                                            known_as_of=stamp(at(first) - timedelta(microseconds=1)))
    at_import = store.read_opportunities(evidence_db, scope="current", as_of=cut, known_as_of=first)
    prior_cut = store.read_opportunities(evidence_db, scope="current", as_of=stamp(at(cut) - timedelta(microseconds=1)),
                                        known_as_of=first)
    ensure(len(prior_import["items"]) == len(prior_cut["items"]) == 0 and len(at_import["items"]) == 4,
           "ORIGINAL_PORTAL_CLOCK_OR_REGISTRATION_BOUNDARY")
    durable = {entry["card"]["card_id"]: entry for entry in at_import["items"]}
    run_proofs = {}
    for symbol, native in NATIVES.items():
        snapshot = W26 / f"{symbol}_native_05_snapshot.json"
        source = read(snapshot)
        issuer = source["evidence"]["RECENT_OFFICIAL_ISSUER_EVENT"]["data"]
        listing = source["evidence"]["LISTING"]["data"]
        cards = {}
        for mode in ("value", "short_term"):
            native_01 = invoke([ORIGINAL_RESEARCH, "judge", snapshot, "--expected-sha256", source["snapshot_sha256"],
                                "--path", mode, "--policy-id", POLICY, "--close-state", quote_state])
            card = native_01["output"]["card"]
            saved = durable[card["card_id"]]
            ensure(card == saved["card"] and not saved["can_create_execution_target"]
                   and card["permanent_security_id"] == f"SHARADAR:{native}" and card["exchange_mic"] == "XNAS"
                   and card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False,
                   "01_REPLAY_OR_REGISTERED_SOURCE_SCOPE_CHANGED")
            path = out / f"{symbol}_{mode}_actual_01_replay.json"
            original = write(path, native_01["output"])
            native_02 = invoke([SELECT / "selection.py", "--judgment-card", path, "--admission-id",
                                 "NO_LIVE_01_02_ADMISSION_EXISTS"], code=2, reason="ANNOTATION_OR_UNQUALIFIED_CARD")
            empty = {field: card[field] for field in current_intake.EMPTY}
            ensure(all(value is None for value in empty.values()), "NEW_FORMAL_INPUT_FOUND_REQUIRES_ACTUAL_ADMISSION_HANDLING")
            cards[mode] = {"01_native_replay": {"argv": native_01["argv"], "exit": native_01["exit"], "artifact": original},
                           "current_durable_portal_card_matches": True, "analysis_target_possible": False,
                           "decision": card["decision"], "native_01_reasons": card["reason_codes"],
                           "exact_null_fields": empty, "card_id": card["card_id"], "current_original_02": native_02,
                           "price_reference": card["close_reference"]}
        run_proofs[symbol] = {"permanent_security_id": f"SHARADAR:{native}", "issuer_published_at": issuer["published_at"],
                              "issuer_original_event_date": cards["value"]["01_native_replay"]["artifact"]["path"]
                              and public[symbol]["issuer_date"],
                              "issuer_SEC_acceptance_distinct_from_first_publication": public[symbol].get("sec_accepted_local"),
                              "issuer_actual_local_observation": issuer["ingested_at"],
                              "listing_actual_local_observation": listing["ingested_at"],
                              "durable_portal_first_at": first, "card_evidence_as_of": cut,
                              "known_security_case_snapshot": pin(snapshot), "cards": cards}
    previous = check_valuation(quote_state, "2026-12-07", cut, "read")
    missing_month = check_valuation(quote_state, "2026-11-30", cut, "CLOSE_BATCH_NOT_VISIBLE")
    current = check_valuation(quote_state, "2026-12-08", stamp(datetime.now(timezone.utc)), "CLOSE_BATCH_NOT_VISIBLE")
    ensure(all(pin(path) == value for path,value in actual.items()) and pin(copied)["sha256"] == actual[native_quotes]["sha256"],
           "SHARED_OR_PRIVATE_SOURCE_BYTES_CHANGED")
    return {"actual_current_proofs": run_proofs, "native_current_01_audit": native_audit,
            "portal_current_namespace_recheck": {"one_microsecond_before_evidence_cut_count": len(prior_cut["items"]),
                "one_microsecond_before_real_local_registration_count": len(prior_import["items"]),
                "real_local_registration_exact_count": len(at_import["items"]), "first_visible_at": first},
            "separate_05_readback": [previous, missing_month, current],
            "protected_actual_files": list(actual.values()), "raw_issuer_documents": natural_documents}


def check_valuation(state, day, cutoff, expected):
    result = invoke(["-m", "domains.data_support.close_batches", "read-session", "--state", state,
                     "--session", day, "--as-of", cutoff], cwd=PORTAL, code=0 if expected == "read" else 2,
                    reason=None if expected == "read" else expected)
    if expected == "read":
        ensure(result["output"]["marks_only"] and
               {row["security_id"] for row in result["output"]["revisions"]} ==
               {f"SHARADAR:{n}" for n in NATIVES.values()}, "ACTUAL_05_VALUATION_UNEXPECTED")
    return result


def raw_score_inputs():
    contract, refs, _, batches, schedule = selection.load_source()
    eligible_ref = contract["inputs"]["eligibility"]
    ids = set(pq.read_table(BytesIO(selection.checked_bytes(eligible_ref)), columns=["security_id"], use_threads=False,
                    filters=[("score_month", "==", 202512), ("eligible", "==", True)])["security_id"].to_pylist())
    m = max(period for _, period in batches)
    ensure(len(batches) == 384 and m == "202512" and
           all((factor, period) not in batches and (factor, period) not in schedule
               for factor in FACTORS for period in ("202610", "202611", "202612")),
           "ACTUAL_CURRENT_SCORE_FOUND_OR_FROZEN_REGISTRY_DRIFT")
    old = {}
    for factor in FACTORS:
        entry = batches[factor, m]
        meta = json.loads(selection.checked_bytes(entry["metadata"]))
        scores = selection.receive_scores(entry, meta, selection.checked_bytes(meta["files"]["scores.csv"]),
                                           ids, selection.instant(meta["signal_available_at"]))
        ranked = {sid: n for n, sid in enumerate(selection.ranked(scores, len(scores)), 1)}
        old[factor] = {"time": meta["signal_available_at"], "batch_id": meta["batch_id"], "count": len(scores),
                       "exact_old_rows": {symbol: {"raw_frozen_percentile_score": str(scores[f"SHARADAR:{native}"]),
                                                       "rank": ranked[f"SHARADAR:{native}"]}
                                          for symbol, native in NATIVES.items()}}
    spec = spec_from_file_location("original_native_d_calculator", ANALYSIS / "calculator.py")
    calculator = module_from_spec(spec)
    spec.loader.exec_module(calculator)
    interface = read(ANALYSIS / "input_interface.json")
    binds = {item["role"]: item for item in interface["source_bindings"]}
    approved = read(APPLICABILITY / "review_batch_v2_1/batch_interface_v2_1.json")
    sessions = pd.read_csv(approved["calendar"]["path"]).rename(columns={"close": "close_at"})
    sessions["session_date"] = pd.to_datetime(sessions.session_date).dt.strftime("%Y-%m-%d")
    datasets = approved["datasets"]
    calendar = pin(Path(approved["calendar"]["path"]))
    cut = read(COVERAGE)["legacy_rule_clock_utc"]
    req = [row["trade_date"] for row in read(COVERAGE)["Mom12m"]["required_exact_price_dates"]]
    names = list(NATIVES.values())
    elligible_month = pq.read_table(BytesIO(selection.checked_bytes(binds["eligibility"])), columns=["permaticker"],
                                    filters=[("score_month", "==", int(PERIOD))])
    ensure(elligible_month.num_rows == 0, "CURRENT_PIT_ELIGIBILITY_ROWS_FOUND")
    price_source = pq.read_table(BytesIO(selection.checked_bytes(binds["quotes"])), use_threads=False,
        filters=[("permaticker", "in", names), ("date", "in", list(map(date.fromisoformat, req)))]).to_pandas()
    disclosure = pq.read_table(BytesIO(selection.checked_bytes(binds["annual_assets"])), use_threads=False,
        filters=[("permaticker", "in", names), ("date", ">=", date(2023,1,1))]).to_pandas()
    ensure(len(price_source) == 24, "TWELVE_EXACT_PRICE_ENDS_PER_SECURITY_REQUIRED")
    extras = {"notices": pd.read_csv(datasets["financial_reliability_notices"], keep_default_na=False),
              "overlay": read(Path(datasets["KHC_asset_version_overlay"])),
              "exceptions": read(Path(datasets["rights_use_exceptions"]))}
    full_assets, assets_source = vendor("fundamentals", ["ticker", "dimension", "date", "reportperiod", "assets",
                              "lastupdated", "fiscalperiod", "fxusd"], [("ticker", "in", list(NATIVES)),
                              ("dimension", "==", "ARY"), ("date", ">=", "2025-01-01")])
    ticker, ticker_source = vendor("tickers", ["ticker", "permaticker", "cusips", "table", "category", "currency"],
                                   [("ticker", "in", list(NATIVES)), ("table", "==", "stocks")])
    ensure(sorted((r["ticker"], int(r["permaticker"]), r["category"]) for r in ticker) ==
           sorted((key, value, "Domestic Common Stock") for key,value in NATIVES.items()), "VENDOR_PERMANENT_ID_MISMATCH")
    newer_features, result = {}, {}
    for symbol, native in NATIVES.items():
        first = price_source.loc[price_source.permaticker.eq(native)].sort_values("date")
        bound = disclosure.loc[disclosure.permaticker.eq(native)]
        raw_m = calculator.calculate_one("Mom12m", first, PERIOD, cut, sessions, **extras)
        raw_ary = calculator.calculate_one("AssetGrowth", bound, PERIOD, cut, sessions, **extras)
        actual_ary = sorted((row for row in full_assets if row["ticker"] == symbol), key=lambda r: r["reportperiod"])
        prev, latest = actual_ary
        ensure(prev["fiscalperiod"] == "2025-FY" and latest["fiscalperiod"] == "2026-FY"
               and "2026-FY" not in set(bound.fiscalperiod) and Decimal(latest["fxusd"]) == Decimal(prev["fxusd"]) == 1
               and raw_m["quality_status"] == raw_ary["quality_status"] == "valid"
               and len(raw_m["input_evidence"]["input_dates"]) == 12,
               "EXACT_NATIVE_FACTOR_OR_2026_ARY_PAIR_CHANGED")
        with localcontext() as ctx:
            ctx.prec = 40
            independent = Decimal(str(first.iloc[-1]["closeadj"]))/Decimal(str(first.iloc[0]["closeadj"]))-1
            product = Decimal(1)
            prices = [Decimal(str(val)) for val in first.closeadj]
            for a, b in zip(prices, prices[1:]):
                product *= b/a
            newer = Decimal(latest["assets"])/Decimal(prev["assets"])-1
        ensure(abs(independent-Decimal(str(raw_m["raw_value"]))) < Decimal("0.000000000001")
               and abs(independent-(product-1)) < Decimal("0.000000000001"), "ENDPOINT_AND_MONTHLY_RETURN_PRODUCT_DIFFER")
        for row in (raw_m, raw_ary):
            row["model_reference_clock_only"] = row.pop("signal_available_at")
            row["actual_signal_published_at"] = None
            row["actual_02_received_at"] = None
            row["cross_sectional_percentile_score"] = None
        result[symbol] = {"current_bound_D_raw_Mom12m": raw_m | {"independent_decimal_ratio": str(independent),
                "independent_11_exact_return_product": str(product-1),
                "twelve_endpoint_proof": [{"date": d_.isoformat(), "split_total_return_adjusted_close": str(val)}
                                             for d_, val in zip(first.date, first.closeadj)]},
            "bound_D_AssetGrowth_still_old_FY_pair": raw_ary,
            "currently_bound_ARY_periods_since_2023": sorted(bound.fiscalperiod.unique().tolist()),
            "vendor_identity": next(r for r in ticker if r["ticker"] == symbol),
            "real_unbound_FY2025_and_FY2026_rows": actual_ary,
            "unbound_two_FY_ratio_diagnostic_not_a_D_admission": str(newer)}
    return {"native_frozen_score_batches": len(batches), "last_formally_bound_month": m,
            "native_last_frozen_same_id_only": old, "last_old_status_current_202611": "NO_CURRENT_COMPLETE_APPROVED_02_BATCH",
            "actual_current_score_batch_ids": [], "current_month_PIT_membership_rows_in_bound_file": 0,
            "model_reference_clock": cut, "matched_raw_inputs": result,
            "all_input_roles_from_approved_original_interface": {name: binds[name] for name in
                ("eligibility", "quotes", "annual_assets")},
            "calendar": calendar, "locked_aux_inputs": {name: pin(Path(datasets[name])) for name in
                           ("financial_reliability_notices","KHC_asset_version_overlay","rights_use_exceptions")},
            "actual_vendor_raw_asset_source": assets_source, "actual_vendor_raw_identity_source": ticker_source,
            "real_raw_vendor_receipts": {name: vendor_receipt(name) for name in ("stocks", "fundamentals", "tickers")},
            "none_of_the_raw_amounts_were_promoted_to_02": True}


def vendor_receipt(kind):
    file = VENDOR / "evidence" / (kind + ".json")
    data = read(file)
    require = data["status"] == "DOWNLOADED" and at(data["completed_at"]) <= at("2026-11-30T21:00:01Z")
    ensure(require, "RAW_VENDOR_ACTUAL_RECEIPT_NOT_WITHIN_REFERENCE_MODEL_DATE")
    return {"proof_file": pin(file), "actual_project_receipt_at": data["completed_at"],
            "original_download_sha256": data["sha256"], "original_first_published_at": None}


def vendor(table, columns, filters):
    local = VENDOR / "clean" / (table + ".parquet")
    diag = local.with_suffix(".audit.json")
    data = read(diag)
    ensure(local.stat().st_size == data["parquet_bytes"] and
           data["source_sha256"] == vendor_receipt(table)["original_download_sha256"], "RAW_LICENSE_ARCHIVE_CHANGED")
    return (pq.read_table(local, columns=columns, filters=filters, use_threads=False, pre_buffer=False).to_pylist(),
            {"path": str(local), "audited_declared_parquet_sha256": data["parquet_sha256"], "audit": pin(diag)})


if __name__ == "__main__":
    label, = sys.argv[1:]
    ensure(re.fullmatch(r"[a-zA-Z0-9_-]+", label), "PRIVATE_RESULT_DIRECTORY_REQUIRED")
    out = HERE / label
    out.mkdir()
    current_cases = observation(out)
    feature_inputs = raw_score_inputs()
    result = {
        "status": "REAL_CURRENT_01_REPLAY_PASSED_02_REJECTED_AND_SAME_ID_RAW_INPUT_DELTA_REPRODUCED",
        "observed_at_utc": stamp(datetime.now(timezone.utc)), "priority_case": "WMT",
        "current_01_and_02": current_cases, "raw_features_and_batched_score_boundary": feature_inputs,
        "literal_05_licensed_verifier_basis": close_batches.authority()["valuation_basis"],
        "canonical_current_03_approved_count": len(managed_close.registry()["runs"]),
        "formal_02_targets": 0, "orders": 0, "network_calls": 0, "new_data_access_authorization": 0,
        "formal_shared_writes": 0, "concrete_critical_gaps": [
            "01 current reviewed Nasdaq research cards are Replay-only; require approved live strategy policy, native qualification/limits, signed designated source and actual official receipt",
            "05 requires same-security unadjusted firm best ask + executable size, source and MIC with observation/dissemination/project-ingest/validity/cancel timestamps",
            "02 needs explicitly governed 202611 complete point-in-time eligible local denominator, physically missing latest-month Nov30 source, supplier versions including FY2026 vetted against source filings, and actual new producer receipt; the earlier model timestamp is reference only"
        ]}
    print(json.dumps(write(out / "RESULT.json", result), ensure_ascii=False))
