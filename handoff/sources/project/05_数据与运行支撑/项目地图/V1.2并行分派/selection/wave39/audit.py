"""Read the exact OCSI slot and replay 04 with the original unresolved inputs."""
import csv
from datetime import datetime
from decimal import Decimal as D, localcontext
from fractions import Fraction
from hashlib import file_digest
from io import StringIO
import gzip
import json
from pathlib import Path
import re
from subprocess import check_output
import sys

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
sys.path[:0] = [str(SEL / key) for key in ("wave21", "wave31", "wave35")]
import same_pool as model
from audit_membership import ref
from audit_spinoff import ARCHIVE, vendor_rows

KIND = "eligible_universe_equal_weight"
SECURITY = "SHARADAR:191439"
MONTH = "202102"
CLOSE = "2021-03-19"
DAYS = ("2021-03-10", "2021-03-11", "2021-03-12", "2021-03-15", "2021-03-16")
PINS = {
    "basis": ("wave21/comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "seats": ("wave21/selected_window_seats.csv", "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
    "wave33_terms": ("wave33/OCSI_SUPPLEMENT.json", "58304dec74bfe25001324b9b8c18f3999cdc332a58569ea64b6945bf275005b6"),
    "wave33_benchmark": ("wave33/ISOLATED_BENCHMARK.json", "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367"),
    "wave33_native": ("wave33/ORIGINAL_04_READBACK.json", "50272757e81a314f94b5d29ce3fbfb209985790a248479685a076d011a6f4b24"),
    "wave37_stage": ("wave37/RESULT.json", "b004781ea4ee6133066822ce89980e1b81bf7d98bbbe278691b0cb924ac6b3f2"),
    "wave37_priority": ("wave37/CLOSURE_PRIORITY.json", "c7ef8ba47ccb96e4dd0d456a3ec00282320a7a4d8fa06b2212f0fd587a7b12ba"),
    "wave14_archive_index": ("wave14/review.json", "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"),
    "public_samples": ("wave39/PUBLIC_SAMPLE_READBACK.json", "4851a8004d3868d37849f547f5cf68d162920d138b78d0fb7fa32fe72069e7cb"),
    "issuer_form_8937": ("wave39/OCSI-Form-8937.pdf", "653f460e60fc830fb304fc9ba9259125c2d79d7d70d6b4a631f42bf80f7b3fd7"),
    "issuer_tax_distributions": ("wave39/OCSI-Tax-Character-of-Distributions-for-2021.pdf", "b04933d4a14f286fc54f96fa473a363aaa7ec0a4f1ad1181bea4424d7744bb07"),
}
LINKS = {
    "merger_contract": "https://www.sec.gov/Archives/edgar/data/1577791/000119312520280348/d28714dex21.htm",
    "effective_date_and_nav": "https://www.sec.gov/Archives/edgar/data/1577791/000119312521086898/d345330d8k.htm",
    "special_distribution": "https://www.sec.gov/Archives/edgar/data/1577791/000119312521086898/d345330dex991.htm",
    "old_ordinary_distribution": "https://www.sec.gov/Archives/edgar/data/1577791/000119312521027950/d126887dex991.htm",
    "issuer_tax_distributions": "https://s206.q4cdn.com/629311627/files/doc_downloads/tax-information/OCSI-Tax-Character-of-Distributions-for-2021.pdf",
    "issuer_form_8937": "https://s206.q4cdn.com/629311627/files/doc_downloads/tax-information/OCSI-Form-8937.pdf",
    "issuer_tax_index": "https://investors.oaktreespecialtylending.com/resource/tax-information/default.aspx",
    "nasdaq_effective": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-37",
    "nasdaq_reverse_split": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-40",
    "occ_2021_adjustment": "https://infomemo.theocc.com/infomemos?number=48459#page=1",
    "occ_2023_distinct_event": "https://infomemo.theocc.com/infomemos?number=51883#page=1",
    "issuer_2021_first_postclose_report": "https://www.sec.gov/Archives/edgar/data/1414932/000141493221000008/ocsl-03312021x10xq.htm",
    "issuer_2021_annual_report": "https://www.sec.gov/Archives/edgar/data/1414932/000141493221000020/ocsl-09302021x10xk.htm",
    "nasdaq_historical": "https://www.nasdaq.com/products/data/equities/nasdaq",
    "nasdaq_sample_index": "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/",
}


def filing_pdfs(bound):
    form = check_output(["pdftotext", "-layout", str(model.check_ref(bound["issuer_form_8937"])), "-"], text=True)
    tax = check_output(["pdftotext", "-layout", str(model.check_ref(bound["issuer_tax_distributions"])), "-"], text=True)
    require = model.require
    require(all(phrase in form for phrase in ("67402D104", "March 19, 2021", "3/23/2021",
            "Shareholders of fractional shares received cash", "volume-weighted average trading price",
            "consecutive trading days ending on the third trading day preceding the closing date")),
            "FORM8937_EVIDENCE_CHANGED")
    tax_rows = re.findall(r"^\s*(2/12/2021|3/17/2021)\s+(\d+/\d+/2021)\s+\$(\d+\.\d+)", tax, re.M)
    require(tax_rows == [("2/12/2021", "2/26/2021", "0.155"), ("3/17/2021", "3/19/2021", "0.100")],
            "ISSUER_ACTUAL_DISTRIBUTION_ROWS_CHANGED")
    return sorted(tax_rows, key=lambda row: datetime.strptime(row[0], "%m/%d/%Y"))


def exact_calendar(cal_ref):
    body = gzip.decompress(model.check_ref(cal_ref).read_bytes()).decode()
    rows = [r for r in csv.DictReader(StringIO(body)) if DAYS[0] <= r["session_date"] <= CLOSE]
    model.require(tuple(r["session_date"] for r in rows) == (*DAYS, "2021-03-17", "2021-03-18", CLOSE),
                  "FIVE_SESSIONS_OR_CLOSE_CHANGED")
    for i, r in enumerate(rows):
        expected = ("14:30:00", "21:00:00") if i < 3 else ("13:30:00", "20:00:00")
        model.require(tuple(model.clock(r[k]).strftime("%H:%M:%S") for k in ("open", "close")) == expected,
                      "EXPECTED_XNAS_REGULAR_SESSION_CLOCK_CHANGED")
    return [{k:r[k] for k in ("session_date","open","close")} for r in rows]


def exact_seat(ref_):
    with model.check_ref(ref_).open(newline="") as stream:
        rows = [r for r in csv.DictReader(stream) if (r["score_month"], r["security_id"]) == (MONTH, SECURITY)]
    row, = rows
    require = model.require
    require(row["outcome"] == "UNKNOWN_SLOT" and row["frozen_label_status"] == "action_unresolved" and
            row["modeled_return"] == row["frozen_label_return"] == "", "ORIGINAL_UNKNOWN_ROW_CHANGED")
    denominator = int(row["parent_denominator"])
    budget, price = D("1000") / denominator, D(row["entry_open"])
    qty = model.entry_size(price, budget)
    buy = model.cents(qty * price)
    fee = model.cents(buy * model.RATE)
    # Independent rational arithmetic, using the already verified original 1000 USD and denominator.
    ratio = Fraction("1.3371")
    cash_rate = Fraction("0.10")
    rational_qty = Fraction(row["modeled_quantity"])
    exact_budget = Fraction(1000, denominator)
    require(qty == D(row["modeled_quantity"]) == D("0.044955") and price == D("8.30") and
            buy == D(row["buy_notional"]) == D("0.37") and fee == D(row["buy_fee"]) == D("0.00") and
            budget == D(row["starting_slot_usd"]) and budget-buy-fee == D(row["residual_cash_after_buy"]) and
            rational_qty * ratio == Fraction("0.0601093305") and rational_qty * cash_rate == Fraction("0.0044955") and
            exact_budget - Fraction(buy) - Fraction(fee) == Fraction(21, 6700),
            "ORIGINAL_ENTRY_ARITHMETIC_CHANGED")
    model_notional = f"{Fraction(buy) + Fraction(fee)}"
    return row, {
        "initial_budget_usd_exact": str(exact_budget),
        "initial_budget_usd_decimal": str(budget),
        "old_shares_exact_six_dp": str(qty),
        "entry_notional_with_fee_usd_exact": model_notional,
        "remaining_cash_before_action_usd_exact": str(exact_budget - Fraction(buy) - Fraction(fee)),
        "remaining_cash_before_action_usd_decimal": str(budget-buy-fee),
        "gross_special_distribution_right_usd_unrounded_hypothetical": str(qty * D("0.10")),
        "unrounded_new_share_right": str(qty * D("1.3371")),
        "standalone_holder_whole_shares": 0,
        "standalone_holder_fraction_if_agent_first_rounds_aggregate_share_fraction_to_mills": "0.060",
        "conditional_endpoint_expression": "(21/6700 + posted/authorized-recognizable special distribution + exact allocated cash-in-lieu + authorized net whole-share exit proceeds)/(25/67) - 1",
        "binding": "The standalone theoretical calculation does not identify the project's virtual sub-lot's holder or broker rounding/allocation.",
    }


def local_records(archive_check, calendar):
    symbols = ["OCSI", "OCSL"]
    identities, identity_ref = vendor_rows("tickers", ["ticker","permaticker","name","cusips","category","exchange"],
        [("ticker","in",symbols),("table","==","stocks")])
    actions, action_ref = vendor_rows("actions", ["ticker","date","action","contraticker","value"],
        [[("ticker","in",symbols),("date",">=","2021-02-01"),("date","<=","2021-04-01")],
         [("ticker","==","OCSL"),("date","==","2023-01-23")]])
    date_set = ["2021-03-01", *(r["session_date"] for r in calendar), "2021-04-01"]
    stock_fields = ["ticker","date","open","high","low","close","closeunadj","volume","lastupdated"]
    days, stock_ref = vendor_rows("stocks", stock_fields, [("ticker","in",symbols),("date","in",date_set)])
    days = sorted(days, key=lambda row: (row["ticker"], row["date"]))
    require = model.require
    idx = {r["ticker"]:r for r in identities}
    require(idx.keys() == set(symbols) and idx["OCSI"]["permaticker"] == "191439" and
            idx["OCSL"]["permaticker"] == "193788" and "67402D104" in idx["OCSI"]["cusips"].split() and
            "67401P108" in idx["OCSL"]["cusips"].split() and all(r["exchange"] == "NASDAQ" for r in identities),
            "LICENSED_IDENTIFIER_DRIFT")
    expected_action_rows = {
        ("OCSI", "2021-02-11", "dividend", "0.155"),
        ("OCSI", "2021-03-18", "acquisitionby", "250.5"),
        ("OCSI", "2021-03-18", "acquisitionstock", "1.3371"),
        ("OCSI", "2021-03-18", "delisted", "250.5"),
        ("OCSL", "2021-03-12", "dividend", "0.36"),
        ("OCSL", "2021-03-18", "acquisitionof", "250.5"),
        ("OCSL", "2023-01-23", "split", "0.33333"),
    }
    require({tuple(r[k] for k in ("ticker","date","action","value")) for r in actions} == expected_action_rows,
            "LICENSED_ACTION_HISTORY_DRIFT")
    successor = [r for r in days if r["ticker"] == "OCSL" and r["date"] in (*DAYS, "2021-04-01")]
    require(len(successor) == 6 and all(D(r["close"]) == D(r["closeunadj"]) * 3 for r in successor) and
            D(successor[-1]["open"]) / 3 == D("6.19"), "SUCCESSOR_HISTORICAL_PRICE_SCALE_CHANGED")
    old = next(r for r in days if r["ticker"] == "OCSI" and r["date"] == "2021-03-01")
    require(D(old["open"]) == D("8.30") and D(old["volume"]) == 38315 and
            not any(r["ticker"] == "OCSI" and r["date"] in (CLOSE, "2021-04-01") for r in days),
            "OLD_SECURITY_BUY_OR_TERMINAL_DATA_CHANGED")
    archive_idx = {key: archive_check["inputs"][key] for key in ("kibot_prices", "kibot_case_prices", "archive_objects", "archive_aliases",
                                                                  "archived_public_itch_sample_receipt")}
    manifest_matches = {}
    for key in ("kibot_prices", "kibot_case_prices"):
        lines = model.check_ref(archive_idx[key]).read_text().splitlines()
        manifest_matches[key] = [r for line in lines if line.strip() for r in [json.loads(line)]
            if (r.get("symbol") or r.get("ticker")) in symbols]
    raw = next(r for r in manifest_matches["kibot_prices"] if r["adjustment_mode"] == "raw")
    require(len(manifest_matches["kibot_prices"]) == 3 and not manifest_matches["kibot_case_prices"] and
            raw["status"] == "downloaded" and raw["license_status"] == "vendor_license_internal_use_archive_no_redistribution" and
            raw["columns"] == ["date","open","high","low","close","volume"], "KIBOT_EXACT_ARCHIVE_SCOPE_CHANGED")
    source_file = model.check_ref(raw)
    with source_file.open(newline="") as stream:
        picked = {
            day: ohlcv for day, *ohlcv in csv.reader(stream)
            if day[6:]+ "-" + day[0:2] + "-" + day[3:5] in (*DAYS, "2021-04-01")
        }
    require(len(picked) == 6 and picked["04/01/2021"][0] == "6.19", "KIBOT_DAILY_RAW_VERIFY_FAILED")
    aliases = {}
    for key in ("archive_aliases", "archive_objects"):
        with model.check_ref(archive_idx[key]).open(newline="") as stream:
            aliases[key] = [
                {k:r[k] for k in ("sha256","proposed_archive_path","bytes")}
                for r in csv.DictReader(stream) if re.search(r"/OCS[IL]\.csv$", r["proposed_archive_path"])
            ]
    require(len(aliases["archive_aliases"]) == 3 and len(aliases["archive_objects"]) == 2 and
            {x["sha256"] for x in aliases["archive_objects"]} == {r["sha256"] for r in manifest_matches["kibot_prices"]},
            "SOURCE_ARCHIVE_ALIAS_MOVED")
    pcap = model.load_json(archive_idx["archived_public_itch_sample_receipt"])
    require("2023-08-22T13:30:00.000001318Z" in json.dumps(pcap), "LOCAL_CAPTURE_DATE_DRIFT")
    return {
        "identities": idx,
        "archive_actions": sorted(actions, key=lambda r: (r["date"],r["ticker"],r["action"])),
        "licensed_daily_subjects": days,
        "source_refs": {
            "identities": identity_ref, "actions": action_ref, "stocks": stock_ref,
            "terms": ref(ARCHIVE/"DATA_HANDOFF.md"), "archive_register": archive_idx,
            "kibot_exact_daily": {k:raw[k] for k in ("path","sha256","bytes","downloaded_at_utc","license_status","research_status","timestamp_semantics")},
        },
        "kibot_exact_date_row_count": len(picked),
        "archive_objects": aliases,
        "kibot_unadjusted_successor_april_1_daily_open": picked["04/01/2021"][0],
        "sharadar_successor_april_1_split_normalized_daily_open": successor[-1]["open"],
        "confirmed_historical_daily_successor_open_same_basis_usd": "6.19",
        "official_2023_scale_change": "Three 67401P108 shares became one 67401P405 share. Raw Kibot daily open and divided Sharadar daily open agree on 2021-04-01.",
        "official_2021_distributions_vs_archive": "No OCSI 0.10 in bounded Sharadar actions. OCSL 0.36 is split-normalized for 0.12, with 2021-03-15 record and 2021-03-31 payment.",
        "access_swath": "Five official dates in each licensed daily archive. No authorized matched event-by-event trade tape, exchange-agent rate or actual account receipt in the checked archives. The locally captured Nasdaq pcap is 2023-08-22.",
    }


def native_recheck(basis, benchmark, prior_native):
    from importlib.util import module_from_spec, spec_from_file_location
    native_path = SEL.parent / "portal/performance.py"
    spec = spec_from_file_location("wave39_native_04", native_path)
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    market_ref = ref(SEL / "wave20/run/202012-202101-202102/market_benchmark.json")
    market = model.load_json(market_ref)["benchmark_04_input"]
    periods = benchmark["periods"]
    unknowns = [sum(value is None for value in q["member_gross_returns"].values()) for q in periods]
    model.require(unknowns == [10,12,10] and SECURITY in periods[2]["member_gross_returns"] and
                  periods[2]["member_gross_returns"][SECURITY] is None, "EXACT_PRIVATE_WAVE33_OPERAND_CHANGED")
    out = {}
    for name, inputs in basis["original_strategy_reports"].items():
        ledger = model.load_json(inputs["04_input_ref"])
        formal = native.build_report(ledger, market)
        isolated = native.build_report(ledger, market | {KIND:benchmark})
        single_period = native.benchmark_result(KIND, dict(benchmark,periods=[periods[2]]),
                                                ledger, formal["valuations"][2:4])
        model.require(formal == model.load_json(inputs["report_ref"]) and
                      formal["benchmarks"][KIND]["reason"] == "BENCHMARK_NOT_SUPPLIED" and
                      isolated == prior_native[name] and SECURITY in single_period["missing_members"] and
                      single_period["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" and
                      "cumulative_net_return_pct" not in single_period, "ORIGINAL_04_CHANGED")
        out[name] = {"original_report_id":formal["report_id"], "original_reason":formal["benchmarks"][KIND]["reason"],
                     "isolated_report_id":isolated["report_id"], "isolated_full_reason":isolated["benchmarks"][KIND]["reason"],
                     "ocsi_seat_exact_period_native_reason":single_period["reason"],
                     "ocsi_seat_period_unknowns":len(single_period["missing_members"]),
                     "historical_first_input_complete_at":formal["first_input_complete_at"]}
    return out, {"source":ref(native_path), "market":market_ref}


def run(verify):
    bound = {k:ref(SEL/path, sha) for k, (path,sha) in PINS.items()}
    baseline, prior, later, bench, native, archive, sample = [
        model.load_json(bound[key]) for key in ("basis","wave37_priority","wave37_stage","wave33_benchmark",
                                                  "wave33_native","wave14_archive_index","public_samples")]
    model.require(prior["formal_unknown_before_after"] == [68,68] and
                  later["formal_original_unknown"] == later["formal_original_unknown_after"] == 68 and
                  later["formal_new_returns"] == 0 and later["formal_original_mother_member_months"] == 7899,
                  "FORMAL_SAME_POOL_DRIFT")
    frame = exact_calendar(baseline["input_refs"]["calendar"])
    row, wealth = exact_seat(bound["seats"])
    sources = local_records(archive, frame)
    records = filing_pdfs(bound)
    native_report, native_refs = native_recheck(baseline, bench, native)
    model.require(tuple(sample["target_dates"]) == tuple(day.replace("-","") for day in DAYS) and
                  len(sample["public_itch_indexes"]) == 6 and
                  all(d["http"]["status"] == 200 and not any(d["exact_target_date_filenames"].values())
                      for d in sample["public_itch_indexes"]) and
                  [d["status"] for d in sample["public_sample_headers"]] == [200] + [404]*10 and
                  [d["http"]["status"] for d in sample["published_databento_sample_indexes"]] == [404]*5+[200],
                  "PUBLIC_EXACT_DATE_SCOPE_CHANGED")
    terms = model.load_json(bound["wave33_terms"])
    model.require(terms["special_distribution_per_share_usd"] == "0.10" and terms["merger_ratio"] == "1.3371",
                  "PREVIOUS_MERGER_TERMS_CHANGED")
    result = {
        "state": "OCSI_ISSUER_DISTRIBUTIONS_AND_FIVE_SESSIONS_VERIFIED_EXACT_CASH_IN_LIEU_UNRESOLVED",
        "present_research_captured_at_utc": sample["observed_at_utc"],
        "case": {"security_id":SECURITY,"ticker_at_event":"OCSI","cusip":"67402D104","successor_security_id":"SHARADAR:193788",
                 "successor_ticker":"OCSL","successor_cusip_at_event":"67401P108","member_month":MONTH},
        "formal_unknown_before_after":[68,68],
        "original_member_months":7899,
        "frozen_inputs_changed":False,
        "new_exact_candidates":0,
        "new_formal_returns":0,
        "formal_case_return":None,
        "isolated_case_return":None,
        "frozen_benchmark_row":row,
        "fixed_arithmetic":wealth,
        "public_primary_findings":{
            "contract":{"agreement_date":"2020-10-28","effective_at":"Before Nasdaq regular open on 2021-03-19",
                        "last_parent_trade_date":"2021-03-18","nasdaq_marketplace_suspension_display_date":"2021-03-22",
                        "exchange_ratio":"1.3371",
                        "clause":"2.2",
                        "vwap_symbol_and_venue":"OCSL, 2021 CUSIP 67401P108, Nasdaq Global Select Market",
                        "vwap_method":"Contract calls for the volume-weighted trading price covering all five consecutive Trading Days through the third Trading Day preceding closing, as reported by Bloomberg or successor, or if absent there, another authoritative source selected by OCSL and reasonably acceptable to OCSI.",
                        "rounding":"Aggregate all fractional shares attributable to a single record holder and round calculations to three decimal places. Exact computation stage, micro-lot allocation and final posted cash rounding are still unverified.",
                        "funding_and_disbursement":"Section 2.3 directs OCSL to fund the exchange agent, and section 2.4 sets the holders' entitlement and whole-share distribution terms.",
                        "estimated_2021_03_17_parent_nav_net_of_distribution":"9.45",
                        "estimated_2021_03_17_successor_nav":"7.07",
                        "issuer_nav_purpose":"The disclosed March 17 NAVs are issuer estimates linked to exchange-ratio calculations, and the filed final ratio is controlling. They do not supply the fractional price."},
            "old_company_distributions_from_issuer_accounting":[
                {"record_date":datetime.strptime(rec, "%m/%d/%Y").date().isoformat(),
                 "issuer_payment_date":datetime.strptime(pay, "%m/%d/%Y").date().isoformat(),
                 "per_share_usd":amount, "status_on_frozen_seat":disposition}
                for (rec,pay,amount),disposition in zip(records, ("Before frozen entry; excluded","Eligible under modeled hold through effective event, holder-specific credit unknown"), strict=True)],
            "extra_cash_terms":{"exact_amount_public_source_date":"2021-03-19","continuity_condition":"Record on 2021-03-17 and hold through effective date 2021-03-19",
                                "issuer_aggregate_distribution_accounting_confirmed":True,
                                "holder_credit_confirmation":None},
            "successor_dividend":{"usd_per_original_basis_share":"0.12","record_date":"2021-03-15","payment_date":"2021-03-31",
                                "slot_rule":"The original window held only OCSI on the OCSL record date. Section 2.4(b) addresses only qualifying whole shares; the standalone fraction produces none. Do not add the ordinary OCSL dividend to the slot; pooled-holder allocations remain unverified."},
            "issuer_form_8937":{"signed_date":"2021-03-23","action_box_date":"2021-03-15",
                "action_date_used":"2021-03-19 per the form's operative attachment, SEC completion filing and Nasdaq",
                "confirms_fractional_cash_treatment":True,"disclosed_price_per_whole_share_usd":None,
                "exact_first_public_at":None},
            "occ_2021":{"memo":48459,"CUSIP":"67401P108","whole_shares_per_adjusted_option":133,
                        "cash_in_lieu_shares_per_adjusted_option":"0.71","cash_amount_status":"PENDING in this memo"},
            "occ_2023_exclusion":{"memo":51883,"CUSIP":"67401P405","reason":"Distinct 2023 reverse split and different contract deliverable."},
            "issuer_postclose_accounting":{
                "aggregate_whole_shares_issued":39400011,
                "approx_fair_value_of_stock_usd":242704000,
                "exact_cash_in_lieu_unit_price_usd":None,
                "details":"First post-close 10-Q Note 15 and later 10-K reiterate whole shares issued, accounting consideration and fractional cash treatment. No transfer-agent unit rate, aggregated fractions denominator or holder posting was found there."},
        },
        "vwap_sessions_xnas_calendar":frame[:5],
        "count_back_3_sessions_exclusive_of_closing":[r["session_date"] for r in reversed(frame[5:7])] + [frame[4]["session_date"]],
        "vwap_value_or_payment_proof": {
            "exact_bloomberg_or_contract_approved_value_usd":None,
            "exact_qualified_price_volume_input":None,
            "fractional_rate_from_paying_and_exchange_agent_usd":None,
            "aggregate_record_holder_old_shares":None,
            "fractional_entitlement_after_holder_aggregation":None,
            "whole_ocsl_shares_actually_allocated_to_sub_lot":None,
            "actual_special_distribution_cash_credit_usd":None,
            "actual_cash_in_lieu_credit_usd":None,
            "account_value_or_credit_dates":None,
            "cash_available_at_2021_04_01_open_evidence":None,
            "receivable_available_at_2021_04_01_open_evidence":None,
            "exact_historical_project_first_receipt_at":None,
            "next_closed_evidence": [
                "Bloomberg or alternate authoritative OCSL-approved and OCSI-acceptable March 10/11/12/15/16 exact reported per-share VWAP on then-effective price basis, including methodology and provenance, or a paying/exchange-agent final rate bound to both CUSIPs and the 2021 event.",
                "If reconstructing authorized exchange trade data, provide eligible trade conditions/sessions, per-event original dollar price and size, deduplicated/corrected events and reportable scope; then confirm exact match to the approved source method.",
                "Paying/exchange-agent or custodian evidence of eligible record holding, holder-level whole/fraction split and rounding, any broker allocation to a beneficial micro-lot, gross/net distribution and fractional cash actually posted. Preserve precise settlement/accounting availability and any reinvestment or withholding.",
                "Document what the project actually received and when. For a research-only benchmark valuation, bind an approved allocation and recognition convention to the necessary source timestamps before numeric rerun."
            ]
        },
        "local_license_and_exact_daily_archive":sources,
        "public_sample_scope":{
            "primary_nasdaq_index_visible_2021_sample_dates":sample["public_itch_indexes"][1]["available_2021_date_codes_from_visible_file_names"],
            "sample_indexes_checked":6,"exact_date_headers_checked":10,"exact_target_date_sample_objects":0,
            "databento_exact_date_index_misses":5,
            "occ_public_search_web_index_status":"Public memo search page rendered; direct programmatic fetch returned 403; targeted public searches returned pending 48459 and the unrelated 2023 final rather than an exact 2021 finalized rate.",
            "contract_authorized_price_found":False,
            "historical_sample_limit":"Listed sample coverage only. Secure Nasdaq historical archives describe a subscriber route. No new purchase, login, license extension, paid enquiry or trade payload."
        },
        "new_event_historical_project_received_at":None,
        "original_04_existing_inputs_replayed":native_report,
        "source_links":LINKS,
        "sealed_input_refs":bound | {"calendar":baseline["input_refs"]["calendar"],"original_04":native_refs,
                                     "original_strategy_reports":baseline["original_strategy_reports"]},
    }
    path = HERE/"RESULT.json"
    if verify:
        model.require(json.loads(path.read_bytes()) == result, "SEALED_WAVE39_RESULT_MISMATCH")
    else:
        path.write_text(json.dumps(result, indent=2, ensure_ascii=False)+"\n")
    print(result["state"], result["formal_unknown_before_after"], result["new_exact_candidates"],
          {name:e["ocsi_seat_exact_period_native_reason"] for name,e in native_report.items()})


if __name__ == "__main__":
    model.require(sys.argv[1:] in (["stage"], ["verify"]), "USE_STAGE_OR_VERIFY")
    with localcontext() as ctx:
        ctx.prec = 48
        run(sys.argv[1] == "verify")
