"""Read the exact historic labels, local sources and unchanged 04 rejection paths."""
from copy import deepcopy
import csv
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
ROOT = HERE.parents[4]
DATA = ROOT / "因子研究与量化选股/研究数据"
PRIOR = SEL / "next_same_pool_evidence_candidate"
spec = spec_from_file_location("native_frozen_pool_replay", PRIOR / "audit.py")
base = module_from_spec(spec)
spec.loader.exec_module(base)
SEC_ROOT = DATA / "纳斯达克免费数据获取_2026-11-30/raw"
SEC_ZIP = SEC_ROOT / "submissions.zip"
MARKET_DATES = ["2021-01-04", "2021-01-25", "2021-01-26", "2021-02-01",
                "2021-02-22", "2021-03-01", "2021-03-19", "2021-03-22", "2021-04-01"]
SUBJECTS = (
    ("202012", "EIDX", "SHARADAR:116512", "BBIO", "0001731831",
     {"25-NSE": "0001354457-21-000105", "8-K": "0001193125-21-017109"}),
    ("202101", "ZAGG", "SHARADAR:195079", None, "0001296205",
     {"25-NSE": "0001354457-21-000257", "8-K": "0001628280-21-002618"}),
    ("202102", "NEOS", "SHARADAR:157108", "AYTU", "0001467652",
     {"25-NSE": "0001354457-21-000372", "8-K": "0001213900-21-016770"}),
)
ISSUES = {
    "EIDX": "Original election or non-election and proration, the five-session contract VWAP or exchange-agent "
            "rate, and holder allocation/credit. BBIO daily open only prices a possible successor share leg.",
    "ZAGG": "The closing document has USD 4.20 cash plus contingent right up to USD 0.30. Obtain actual holder "
            "cash and right allocation, and approved horizon value or definite payout trace for the right.",
    "NEOS": "The supplier ratio is 0.1088 AYTU. Obtain original legal fractional-share settlement method "
            "and rate, the period-specific AYTU class/scale, and actual holder share/fraction allocation and credit.",
}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def each_filing():
    meta = base.load(SEC_ZIP.with_suffix(".zip.meta.json"))
    check(meta["status"] == "downloaded" and meta["bytes"] == SEC_ZIP.stat().st_size, "SEC archive receipt drift")
    out = {}
    with ZipFile(SEC_ZIP) as archive:
        for _, ticker, _, _, cik, wanted in SUBJECTS:
            raw = archive.read(f"CIK{cik}.json")
            payload = json.loads(raw)
            check(int(payload["cik"]) == int(cik), "wrong issuer submission member")
            recent = payload["filings"]["recent"]
            filings = {}
            for form, accession in wanted.items():
                i = recent["accessionNumber"].index(accession)
                check(recent["form"][i] == form, f"filing form mismatch {accession}")
                filings[form] = {"accession": accession, "edgar_accepted_at": recent["acceptanceDateTime"][i],
                                 "document": recent["primaryDocument"][i]}
            out[ticker] = {"filings": filings, "member_sha256": sha256(raw).hexdigest(),
                           "archive_received_at": meta["downloaded_at_utc"], "cik": cik}
    return out


def licensed_rows():
    symbols = sorted({symbol for _, ticker, _, successor, _, _ in SUBJECTS
                      for symbol in (ticker, successor) if symbol})
    scope = [("ticker", "in", symbols)]
    identities, identity_ref = base.vendor_rows("tickers", ["ticker", "permaticker", "cusips", "category"], scope + [("table", "=", "stocks")])
    actions, actions_ref = base.vendor_rows("actions", ["ticker", "date", "action", "contraticker", "value"],
                                           scope + [("date", ">=", "2021-01-01"), ("date", "<=", "2021-04-01")])
    fields = ["ticker", "date", "open", "volume", "close", "closeunadj", "lastupdated"]
    prices, prices_ref = base.vendor_rows("stocks", fields, scope + [("date", "in", MARKET_DATES)])
    manifest = base.ARCHIVE / "download_manifest.json"
    received = {v["table"]: v["completed_at"] for v in base.load(manifest)["tables"] if v["table"] in {"stocks", "actions", "tickers"}}
    check(len(identities) == len(symbols), "licensed white-listed security identity drift")
    return ({row["ticker"]: row for row in identities}, actions, prices, received,
            {"identity": identity_ref, "actions": actions_ref, "prices": prices_ref, "actual_batch": base.ref(manifest),
             "licensed_scope": base.ref(base.ARCHIVE / "DATA_HANDOFF.md")})


def exact_intake(w40, filings):
    accessions = {v["accession"] for item in filings.values() for v in item["filings"].values()}
    inherited = w40["checked_original_or_equivalent_intake"]["checked_registries_and_exact_accession_hits"]
    lookup = {}
    for title, entry in inherited.items():
        path = Path(entry["source"]["path"])
        bound = base.ref(path, entry["source"]["sha256"])
        with path.open() as stream:
            hits = []
            for line_no, line in enumerate(stream, 1):
                for accession in sorted(accessions):
                    if accession not in line and accession.replace("-", "") not in line:
                        continue
                    hit = {"accession": accession, "line": line_no}
                    if path.suffix == ".jsonl":
                        row = json.loads(line)
                        hit.update({k: row[k] for k in ("status", "downloaded_at_utc", "attempted_at_utc",
                                                        "acceptance_at_utc", "terminal_cashflow") if k in row})
                        if row.get("status") == "downloaded" and row.get("accession") == accession:
                            artifact = Path(row["path"]).resolve()
                            check(artifact.is_relative_to(DATA) and artifact.stat().st_size == row["bytes"],
                                  "local downloaded filing drift")
                            hit["actual_body"] = base.ref(artifact, row["sha256"])
                    hits.append(hit)
        lookup[title] = {"source": bound, "matches": hits}
    return lookup


def aytu_price_scale(neos):
    kibot = SEC_ROOT.parent
    with (kibot / "price_manifest.jsonl").open() as handle:
        receipt, = [row for row in map(json.loads, handle) if row.get("symbol") == "AYTU"
                    and row.get("adjustment_mode") == "raw" and row.get("status") == "downloaded"]
    path = Path(receipt["path"]).resolve()
    check(path == kibot / "raw/kibot/raw/AYTU.csv", "Kibot approved daily price object drift")
    ref = base.ref(path, receipt["sha256"])
    with path.open(newline="") as handle:
        raw, = [row for row in csv.reader(handle) if row[0] == "04/01/2021"]
    successor, = neos["successor_daily_mark_context"]
    scale = Decimal(successor["close"]) / Decimal(successor["closeunadj"])
    check(len(raw) == 6 and scale == 20 and Decimal(successor["open"]) / scale == Decimal(raw[1])
          and raw[4] == successor["closeunadj"], "daily comparable price-scale evidence drift")
    return {"kibot_context_only": ref, "actual_intake": receipt["downloaded_at_utc"],
            "scope": receipt["license_status"], "record_clock_semantics": receipt["timestamp_semantics"],
            "raw_daily_open": raw[1], "daily_scale_divisor": str(scale),
            "converted_sharadar_daily_open": str(Decimal(successor["open"]) / scale)}


def read_seats(basis, refs, gap_sets):
    frozen = base.rows(Path(refs["seats"]["path"]))
    identity, actions, prices, licensed_received, sources = licensed_rows()
    filings = each_filing()
    checks = {}
    for index, (month, ticker, security, successor, _, _) in enumerate(SUBJECTS):
        seat, = [row for row in frozen if row["score_month"] == month and row["security_id"] == security]
        label_source = basis["selected_label_refs"][month]
        label, = [r for r in base.rows(base.model.check_ref(label_source)) if r["security_id"] == security and r["horizon_id"] == "1m"]
        statement = base.model.value_status(label, None, None)
        check(security in gap_sets[index] and seat["outcome"] == "UNKNOWN_SLOT"
              and seat["entry_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
              and seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
              and statement == ("FROZEN_ACTION_UNRESOLVED", None), "unexpected frozen label state")
        before = datetime.fromisoformat(seat["entry_at"])
        after = datetime.fromisoformat(seat["exit_at"])
        sec = filings[ticker]
        for filing in sec["filings"].values():
            check(before < datetime.fromisoformat(filing["edgar_accepted_at"]) < after
                  < datetime.fromisoformat(sec["archive_received_at"]), "SEC visibility order changed")
        for delivery in licensed_received.values():
            check(datetime.fromisoformat(delivery) > after, "licensed historical bulk delivery unexpectedly timely")
        first, = [r for r in prices if r["ticker"] == ticker and r["date"] == before.date().isoformat()]
        successor_open = [r for r in prices if r["ticker"] == successor and r["date"] == after.date().isoformat()]
        check(first["open"] == seat["entry_open"] and not any(
            r["ticker"] == ticker and r["date"] == after.date().isoformat() for r in prices),
            "historical daily opening source disjoint")
        check(len(successor_open) == (1 if successor else 0), "successor branch differs")
        vendor_action, = [r for r in actions if r["ticker"] == ticker and r["action"] in {"acquisitionstock", "acquisitioncash"}]
        check(vendor_action["value"] == {"EIDX": "1.85", "ZAGG": "4.2", "NEOS": "0.1088"}[ticker], "contract indication drift")
        checks[ticker] = {"month": month, "security_id": security,
                          "frozen_decision_at": seat["decision_at"], "planned_model_entry_at": seat["entry_at"],
                          "valuation_cutoff": seat["exit_at"], "gross_return": None, "account_settlement": None,
                          "02_literal_refusal": statement[0], "02_label": label, "native_label_source": label_source,
                          "permanent_identity": identity[ticker], "daily_entry_model_reference": first,
                          "successor_identity_today_cusip_history": identity[successor] if successor else None,
                          "successor_daily_mark_context": successor_open, "licensed_action": vendor_action,
                          "case_filing_clocks": sec, "historical_project_receipt_proved": False,
                          "missing_economic_inputs": ISSUES[ticker]}
    return checks, sources, licensed_received, filings


def main():
    refs = {name: base.ref(SEL / location, sha) for name, (location, sha) in base.PINS.items()}
    basis = base.load(Path(refs["basis"]["path"]))
    formal = base.rows(Path(refs["gaps"]["path"]))
    gap_sets = [{row["security_id"] for row in formal if row["score_month"] == month} for month in base.MONTHS]
    check([len(v) for v in gap_sets] == [18, 28, 22], "formal month counts changed")
    w40 = base.load(Path(refs["wave40"]["path"]))
    checks, sources, received, filings = read_seats(basis, refs, gap_sets)
    clock_checks = exact_intake(w40, filings)
    for ticker, seat in checks.items():
        filing = seat["case_filing_clocks"]["filings"]["25-NSE"]
        download, = [hit for hit in clock_checks["free_nasdaq_event_source"]["matches"]
                     if hit["accession"] == filing["accession"] and "actual_body" in hit]
        check(datetime.fromisoformat(download["acceptance_at_utc"]) == datetime.fromisoformat(filing["edgar_accepted_at"])
              and datetime.fromisoformat(download["downloaded_at_utc"]) > datetime.fromisoformat(seat["valuation_cutoff"])
              and download["terminal_cashflow"] is None, f"exchange form timestamp/cash inference changed for {ticker}")
        seat["exact_exchange_form_actual_project_download"] = download
    checks["NEOS"]["successor_daily_scale_control"] = aytu_price_scale(checks["NEOS"])
    before = base.load(PRIOR / "ISOLATED_04_PACKETS.json")
    latest = deepcopy(before["wave40_holder_sensitivity"])
    sync_path = SEL / "april2021_merger_clock_audit/RESULT.json"
    sync = base.load(sync_path)
    last_month = latest["periods"][-1]
    last_month["member_gross_returns"]["SHARADAR:193887"] = sync["cash_entitlement_sensitivity"]["isolated_denominator"]["gross_return_decimal"]
    sync_capture = base.load(sync_path.with_name("PUBLIC_CLOCKS.json"))["captured_at"]
    last_month["available_at"] = sync_capture
    latest["benchmark_id"] = "latest-isolated-CFBI-SYNC-reference-only"
    packets = {"original_nulls": before["original_nulls"], "wave40_actual_eligibility_clock": before["wave40_actual_eligibility_clock"],
               "isolated_cfbi_sync_still_missing": latest}
    market = base.load(Path(refs["market"]["path"]))["benchmark_04_input"]
    readback = base.run_native(basis, market, packets, gap_sets)
    outcomes = {}
    for strategy, report in readback.items():
        decisions = {}
        for scenario, body in report["scenarios"].items():
            checks_by_month = body["monthly"]
            decisions[scenario] = {
                "report_id": body["full_report"]["report_id"],
                "monthly_missing_counts": [row["unresolved_count_in_input"] for row in checks_by_month],
                "exact_native_cases": {ticker: {"reason": row["reason"],
                                               "same_seat_still_missing": seat["security_id"] in row["native_result"].get("missing_members", ())}
                                       for (ticker, seat), row in zip(checks.items(), checks_by_month, strict=True)},
            }
        check(decisions["isolated_cfbi_sync_still_missing"]["monthly_missing_counts"] == [4, 4, 3]
              and all(v["same_seat_still_missing"] for v in decisions["isolated_cfbi_sync_still_missing"]["exact_native_cases"].values()),
              "three candidate seats were not read back natively")
        outcomes[strategy] = {"root_original_report_id": report["original_report_id"],
                              "root_original_closed_nav": report["original_closed_nav"], "scenarios": decisions}
    old_path = SEL / "wave11/cash_counterfactual.json"
    old = base.load(old_path)
    old_months = {month: {"frozen_seats": data["eligible_denominator"],
                         "frozen_missing": data["eligible_denominator"]-data["frozen_valid_numeric_stock_labels"],
                         "cash_scenario_remaining": data["unknown_after_cash_counterfactual"]} for month, data in old["periods"].items()}
    report = {"status": "THREE_EXACT_ORIGINAL_02_04_MISSING_SEATS_REPRODUCED_NO_HISTORICAL_RECEIPT",
              "verified_at": datetime.now(timezone.utc).isoformat(),
              "windows": {"202012-202102": {"formal_seats": len(base.rows(Path(refs["seats"]["path"]))),
                                            "formal_missing": [18, 28, 22], "isolated_cfbi_sync_missing": [4, 4, 3]},
                          "202104-202106": {"formal_without_frozen_label": old["formal_frozen_unlabeled_count"],
                                            "counts_by_scoring_month": old_months, "evidence": base.ref(old_path)}},
              "selected_seats": checks, "native_04_both_strategy_reports": outcomes,
              "exact_receipt_index_checks": clock_checks, "exact_receipt_index_check_scope": "no historical project receipt proved in these indexed sources",
              "licensed_archive_actual_receive_times": received, "licensed_sources": sources,
              "sec_original_metadata_receipt": base.ref(SEC_ZIP.with_suffix(".zip.meta.json")),
              "pinned_authoritative_inputs": refs, "isolated_existing_sync_result": base.ref(sync_path),
              "formal_labels_written": 0, "formal_returns_added": 0, "account_or_broker_actions": 0}
    (HERE / "RESULT.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(report["status"], report["verified_at"])


if __name__ == "__main__":
    main()
