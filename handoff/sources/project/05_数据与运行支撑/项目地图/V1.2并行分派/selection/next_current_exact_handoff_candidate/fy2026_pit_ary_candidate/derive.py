"""Bind four license-scoped ARY rows to actual SEC filings and real project receipts."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from zipfile import ZipFile
import json
import re
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from verify import (ANALYSIS, APPLICABILITY, NATIVES, PERIOD, PROJECT, SELECT, at, ensure, pin, read, stamp, vendor,
                    vendor_receipt, write)

SEC = APPLICABILITY.parent / "纳斯达克免费数据获取_2026-11-30"
CIKS = {"WMT": "0000104169", "MSFT": "0000789019"}
CUSIPS = {"WMT": "931142103", "MSFT": "594918104"}
CUTOFF = "2026-11-30T21:00:01Z"
SCHEMA = "02.research_candidate.dual_security_ARY_source_binding.v1"
SOURCE_FIELDS = ["ticker", "dimension", "calendardate", "date", "reportperiod", "fiscalperiod", "lastupdated",
                 "assets", "fxusd", "sharesbas", "sharefactor", "price"]


def member_scope(kind, authority):
    source = SEC / "raw" / (kind + ".zip")
    receipt_path = source.with_suffix(".zip.meta.json")
    receipt = read(receipt_path)
    declared, = [x for x in authority if x.get("path") == str(source)]
    ensure(receipt["status"] == "downloaded" and receipt["http_status"] == 200
           and declared["sha256"] == receipt["sha256"] and declared["bytes"] == receipt["bytes"] == source.stat().st_size
           and declared["downloaded_at_utc"] == receipt["downloaded_at_utc"]
           and "local research with source attribution" in declared["license_status"],
           "SEC_LOCAL_ARCHIVE_ACQUISITION_OR_PERMITTED_PURPOSE_DRIFT")
    evidence = {"archive": str(source), "bytes": receipt["bytes"], "previously_recorded_archive_sha256": receipt["sha256"],
                "archive_receipt": pin(receipt_path), "copyright_and_use": declared["license_status"],
                "project_received_at": receipt["downloaded_at_utc"], "opened_members": {}}
    members = {}
    with ZipFile(source) as archive:
        for symbol, cik in CIKS.items():
            name = "CIK" + cik + ".json"
            info = archive.getinfo(name)
            raw = archive.read(info)
            ensure(len(raw) == info.file_size, "SEC_MEMBER_EXTENT_OR_CRC_MISMATCH")
            data = json.loads(raw)
            ensure(str(data["cik"]).zfill(10) == cik, "SEC_EXACT_CIK_MISMATCH")
            evidence["opened_members"][symbol] = {"member_path": name, "sha256": sha256(raw).hexdigest(),
                                                   "bytes": len(raw), "zip_crc32": format(info.CRC, "08x")}
            members[symbol] = data
    return evidence, members


def open_archives():
    manifest = SEC / "manifest.json"
    authority = read(manifest)
    slots = [value for value in authority.values() if isinstance(value, list)
             and any(isinstance(entry, dict) and str(entry.get("path","")).endswith("/companyfacts.zip") for entry in value)]
    rows, = slots
    return pin(manifest), {kind: member_scope(kind, rows) for kind in ("companyfacts", "submissions")}


def bind_class(symbol, raw, identity, filings):
    recorded = next(row for row in identity if row["ticker"] == symbol)
    ensure(raw["ticker"] == recorded["ticker"] == symbol and int(recorded["permaticker"]) == NATIVES[symbol]
           and recorded["currency"] == "USD" and recorded["category"] == "Domestic Common Stock"
           and CUSIPS[symbol] in recorded["cusips"].split()
           and symbol in filings.get("tickers", []), "RAW_SYMBOL_OR_PERMANENT_CLASS_MISMATCH")
    ensure(raw["dimension"] == "ARY" and raw["fiscalperiod"] in {"2025-FY","2026-FY"}
           and Decimal(raw["fxusd"]) == 1 and Decimal(raw["assets"]).is_finite() and Decimal(raw["assets"]) > 0,
           "RAW_ARY_FISCAL_CURRENCY_OR_ASSET_FIELDS_INVALID")
    return recorded


def primary_fact(raw, fact_export, filing_export, expected_accession=None):
    report_end, vendor_filing = raw["reportperiod"], raw["date"]
    units = fact_export["facts"]["us-gaap"]["Assets"]["units"]["USD"]
    batch = filing_export["filings"]["recent"]
    ensure(len({len(batch[x]) for x in ("accessionNumber", "filingDate", "reportDate", "form",
                                      "acceptanceDateTime", "primaryDocument", "items")}) == 1,
           "SEC_SUBMISSIONS_COLUMN_LENGTH_MISMATCH")
    matching = []
    fiscal_year = int(raw["fiscalperiod"][:4])
    for row in units:
        if (row["end"], row["filed"], row["form"], row["fp"], row["fy"]) != (
                report_end, vendor_filing, "10-K", "FY", fiscal_year):
            continue
        if expected_accession is not None and row["accn"] != expected_accession:
            continue
        indices = [i for i,value in enumerate(batch["accessionNumber"]) if value == row["accn"]]
        if len(indices) != 1:
            continue
        index, = indices
        if (batch["reportDate"][index], batch["filingDate"][index], batch["form"][index]) != (
                report_end, vendor_filing, "10-K"):
            continue
        matching.append((row, index))
    ensure(len(matching) == 1, "NO_UNIQUE_SAME_FY_PRIMARY_10K_FACT")
    fact, index = matching[0]
    accepted = batch["acceptanceDateTime"][index]
    ensure(Decimal(fact["val"]) == Decimal(raw["assets"]), "SEC_PRIMARY_ASSETS_VALUE_MISMATCH")
    ensure(batch["primaryDocument"][index] and at(accepted) <= at(CUTOFF), "SEC_DISCLOSURE_AFTER_CUTOFF_OR_UNKNOWN")
    amendment = [batch["accessionNumber"][i] for i, form in enumerate(batch["form"])
                 if form == "10-K/A" and batch["reportDate"][i] == report_end and at(batch["acceptanceDateTime"][i]) <= at(CUTOFF)]
    notices = [batch["accessionNumber"][i] for i, form in enumerate(batch["form"]) if form in {"8-K", "8-K/A"}
               and "4.02" in re.split(r",\s*", batch["items"][i] or "")
               and at(accepted) <= at(batch["acceptanceDateTime"][i]) <= at(CUTOFF)]
    ensure(not amendment and not notices, "NEW_NATIVE_AMENDMENT_OR_NONRELIANCE_REQUIRES_REVIEW")
    return {"accession": fact["accn"], "form": fact["form"], "same_report_end": report_end,
            "filing_day": vendor_filing, "accepted_by_sec_at": accepted,
            "primary_document_name": batch["primaryDocument"][index], "tag": "us-gaap:Assets", "unit": "USD",
            "value": fact["val"], "exact_same_report_and_filing_day": True,
            "visible_amendments": amendment, "post_original_acceptance_item_4_02": notices,
            "issuer_first_publication_at": None}


def adapter():
    spec = spec_from_file_location("real_D_calculator", ANALYSIS / "calculator.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    conf = read(APPLICABILITY / "review_batch_v2_1/batch_interface_v2_1.json")
    sessions_path = Path(conf["calendar"]["path"])
    sessions = pd.read_csv(sessions_path).rename(columns={"close":"close_at"})
    sessions["session_date"] = pd.to_datetime(sessions.session_date).dt.strftime("%Y-%m-%d")
    exact_month = sessions.loc[sessions.session_date.str.startswith("2026-11")].iloc[-1]
    ensure(exact_month.session_date == "2026-11-30" and
           (at(exact_month.close_at)+timedelta(seconds=1)) == at(CUTOFF), "ORIGINAL_D_SCORE_MONTH_CLOCK_DRIFT")
    def settings(name):
        return Path(conf["datasets"][name])
    aux = {"notices": pd.read_csv(settings("financial_reliability_notices"), keep_default_na=False),
           "overlay": read(settings("KHC_asset_version_overlay"))}
    return module, sessions, aux, {"calendar": pin(sessions_path), "original_D": pin(ANALYSIS/"calculator.py"),
                                    "nonreliance": pin(settings("financial_reliability_notices")),
                                    "known_overlay": pin(settings("KHC_asset_version_overlay")),
                                    "official_month_end": str(exact_month.close_at)}


def date_if(value):
    return date.fromisoformat(value) if value else None


def native_row(raw, currency, native, availability):
    return {"ticker": raw["ticker"], "dimension": raw["dimension"],
            **{key: date_if(raw[key]) for key in ("calendardate","date","reportperiod","lastupdated")},
            "fiscalperiod": raw["fiscalperiod"],
            **{key: float(raw[key]) if raw[key] else None for key in ("assets","fxusd","sharesbas","sharefactor","price")},
            "permaticker": native, "currency_metadata_at_snapshot": currency,
            "available_after_close_utc": availability[0], "available_plus1_session_close_utc": availability[1],
            "available_plus2_session_close_utc": availability[2], "canonical_ticker": raw["ticker"]}


def point_in_time(cutoff, source_rows, require_month=True):
    query = at(cutoff)
    ensure(query <= at(CUTOFF), "OUTSIDE_BOUNDED_202611_MODEL_CLOCK")
    ensure(all(at(row["actual_independently_provable_input_available_at"]) <= query for row in source_rows),
           "ACTUAL_INDEPENDENT_PROJECT_RECEIPT_OR_DISCLOSURE_NOT_YET_AVAILABLE")
    ensure(not require_month or query == at(CUTOFF), "BEFORE_EXACT_OFFICIAL_MONTH_END_PLUS_ONE_SECOND")


def negative(call, message):
    try:
        call()
    except ValueError as error:
        ensure(str(error) == message, (message,str(error)))
        return message
    raise ValueError("UNEXPECTED_NEGATIVE_CASE_ACCEPTED:"+message)


def run(out):
    roots, archives = open_archives()
    facts_proof, facts = archives["companyfacts"]
    filing_proof, filings = archives["submissions"]
    raw, raw_ref = vendor("fundamentals", SOURCE_FIELDS, [("ticker","in",list(NATIVES)),
                 ("dimension","==","ARY"), ("date",">=","2025-01-01"), ("date","<=","2026-11-30")])
    identity, identity_ref = vendor("tickers", ["ticker","permaticker","cusips","table","category","currency"],
                                     [("ticker","in",list(NATIVES)), ("table","==","stocks")])
    ensure(len(raw) == 4 and len(identity) == 2, "EXACT_FOUR_FISCAL_ROWS_AND_TWO_CLASSES_REQUIRED")
    receipts = {table: vendor_receipt(table) for table in ("fundamentals","tickers")}
    source_clocks = [facts_proof["project_received_at"], filing_proof["project_received_at"],
                     *(record["actual_project_receipt_at"] for record in receipts.values())]
    calculator, sessions, aux, original = adapter()
    interface = read(ANALYSIS/"input_interface.json")
    basis = next(ref for ref in interface["source_bindings"] if ref["role"]=="annual_assets")
    ensure(pin(Path(basis["path"]))["sha256"] == basis["sha256"], "ORIGINAL_D_ARY_BINDING_CHANGED")
    dtype = pq.ParquetFile(basis["path"]).schema_arrow.remove_metadata()
    projections, source_rows = [], []
    for row in sorted(raw, key=lambda row: (row["ticker"],row["reportperiod"])):
        symbol = row["ticker"]
        master = bind_class(symbol, row, identity, filings[symbol])
        sec = primary_fact(row, facts[symbol], filings[symbol])
        conservative_closes = [calculator.available_after(pd.Series([row["date"]]), sessions, delay).iloc[0]
                               for delay in (0,1,2)]
        ensure(all(not pd.isna(value) for value in conservative_closes)
               and conservative_closes[0].to_pydatetime() >= at(sec["accepted_by_sec_at"]),
               "D_AVAILABLE_CLOCK_PRECEDES_ACTUAL_SEC_ACCEPTANCE")
        projections.append(native_row(row, master["currency"], NATIVES[symbol], conservative_closes))
        source_rows.append({"permanent_security_id": f"SHARADAR:{NATIVES[symbol]}", "ticker": symbol,
                            "cusip": CUSIPS[symbol], "vendor_original_row": row, "independent_SEC_filing": sec,
                            "D_conservative_first_close": conservative_closes[0].isoformat(),
                            "actual_independently_provable_input_available_at": stamp(max(
                                [at(clock) for clock in source_clocks]+[at(sec["accepted_by_sec_at"]),
                                 conservative_closes[0].to_pydatetime()])),
                            "actual_project_receipts": {"sec_companyfacts": source_clocks[0],
                               "sec_submissions": source_clocks[1], "sharadar_annual_facts": source_clocks[2],
                               "sharadar_permanent_identity": source_clocks[3]}})
    table = pa.Table.from_pylist(projections, schema=dtype)
    derived = out / "ARY_WMT_MSFT_FY2025_FY2026_research_only.parquet"
    pq.write_table(table, derived)
    reopened = pq.read_table(derived)
    ensure(reopened.schema == table.schema and reopened.equals(table), "NATIVE_SCHEMA_OR_PARQUET_ROUNDTRIP")
    point_in_time(CUTOFF, source_rows)
    cross = reopened.to_pandas()
    output = {}
    for symbol, native in NATIVES.items():
        frame = cross.loc[cross.permaticker.eq(native)].sort_values("reportperiod")
        feature = calculator.calculate_one("AssetGrowth", frame, PERIOD, CUTOFF, sessions, **aux)
        chosen = [item for item in source_rows if item["ticker"] == symbol]
        with localcontext() as context:
            context.prec = 44
            check = Decimal(chosen[1]["independent_SEC_filing"]["value"])/Decimal(chosen[0]["independent_SEC_filing"]["value"])-1
        evidence = feature["input_evidence"]
        ensure(feature["quality_status"] == "valid" and evidence["reportperiods"] ==
               [item["vendor_original_row"]["reportperiod"] for item in chosen] and
               abs(Decimal(str(feature["raw_value"]))-check) < Decimal("1e-14"),
               "ORIGINAL_D_DID_NOT_CONSUME_THE_REAL_NEW_FY_PAIR")
        # The D model's clock is a selected engineering cutoff, not a published score.
        feature["D_model_clock"] = feature.pop("signal_available_at")
        feature["D_model_last_input_clock"] = feature.pop("latest_input_available_at")
        output[symbol] = {"native_D_raw": feature, "decimal_independent_SEC_ratio": str(check),
                          "actual_engineering_observation_utc": stamp(datetime.now(timezone.utc)),
                          "actual_current_02_score_published_at": None, "actual_current_02_received_at": None}
    largest = max(at(row["actual_independently_provable_input_available_at"]) for row in source_rows)
    wmt_prev,wmt_new = [row for row in raw if row["ticker"]=="WMT" and row["fiscalperiod"]=="2025-FY"][0], \
                      [row for row in raw if row["ticker"]=="WMT" and row["fiscalperiod"]=="2026-FY"][0]
    real_other = next(row for row in raw if row["ticker"]=="MSFT")
    comparative_id = next(row["independent_SEC_filing"]["accession"] for row in source_rows
                          if row["ticker"]=="WMT" and row["vendor_original_row"]["fiscalperiod"]=="2026-FY")
    refusals = {"before_actual_joint_archive_receipt": {
                    "cutoff": stamp(largest-timedelta(microseconds=1)),
                    "reason": negative(lambda: point_in_time(stamp(largest-timedelta(microseconds=1)),source_rows),
                                       "ACTUAL_INDEPENDENT_PROJECT_RECEIPT_OR_DISCLOSURE_NOT_YET_AVAILABLE")},
                "archive_receipt_first_visible": {"cutoff": stamp(largest),
                    "all_source_checks_pass": point_in_time(stamp(largest),source_rows,require_month=False) is None},
                "before_official_month_end": negative(lambda: point_in_time("2026-11-30T20:59:59.999999Z",source_rows),
                                                    "BEFORE_EXACT_OFFICIAL_MONTH_END_PLUS_ONE_SECOND"),
                "different_later_model_cutoff": negative(lambda: point_in_time("2026-11-30T21:00:02Z",source_rows),
                                                        "OUTSIDE_BOUNDED_202611_MODEL_CLOCK"),
                "MSFT_raw_row_substituted_for_WMT": negative(lambda: bind_class("WMT",real_other,identity,filings["WMT"]),
                                                           "RAW_SYMBOL_OR_PERMANENT_CLASS_MISMATCH"),
                "FY2026_comparative_10K_cannot_supply_FY2025_original": negative(
                     lambda:primary_fact(wmt_prev,facts["WMT"],filings["WMT"],expected_accession=comparative_id),
                     "NO_UNIQUE_SAME_FY_PRIMARY_10K_FACT"),
                "real_2025_value_substituted_as_current_2026":negative(
                     lambda:primary_fact(wmt_new|{"assets":wmt_prev["assets"]},facts["WMT"],filings["WMT"]),
                     "SEC_PRIMARY_ASSETS_VALUE_MISMATCH")}
    prior = read(HERE.parent/"run_002/RESULT.json")
    ensure(prior["raw_features_and_batched_score_boundary"]["current_month_PIT_membership_rows_in_bound_file"]==0,
           "CURRENT_BATCH_HANDOFF_CHANGED")
    return {"schema": SCHEMA, "status": "TWO_REAL_FY2026_PIT_PAIRS_IN_ORIGINAL_D_RAW_RESEARCH_PASS",
            "at": stamp(datetime.now(timezone.utc)), "original_D_month_end_and_clock": original | {"model_cut": CUTOFF},
            "full_scope": ["SHARADAR:199233","SHARADAR:198508"],
            "independent_SEC_archive_manifest": roots, "archive_proofs": [facts_proof,filing_proof],
            "licensed_vendor_ARY_and_identity": [raw_ref, identity_ref], "isolated_derived_inputs": pin(derived),
            "fiscal_source_rows": source_rows, "current_raw_factor_results": output, "real_input_refusals": refusals,
            "scope_limit": "two named classes and four actual report periods, raw AssetGrowth only",
            "formal_score_rows":0,"formal_target_rows":0,"production_registry_or_freeze_changes":0,"external_calls":0}


if __name__ == "__main__":
    label, = sys.argv[1:]
    ensure(re.fullmatch(r"[a-zA-Z0-9_-]+",label),"EXCLUSIVE_RESEARCH_OUTPUT_DIRECTORY")
    out=HERE/label
    out.mkdir()
    print(json.dumps(write(out/"RESULT.json",run(out)),ensure_ascii=False))
