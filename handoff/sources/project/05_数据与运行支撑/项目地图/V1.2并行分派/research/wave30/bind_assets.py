"""Bind existing licensed ETF and option observations to exact historical 03 events."""
from contextlib import closing
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import file_digest, sha256
import io
import json
from pathlib import Path
import shutil
import sys
from zipfile import ZipFile

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
ASSETS = LANES/"assets"
SPY_PACK = HERE.parent/"wave2/run/etf_for_03.json"
ETF = ASSETS/"wave2/moderator_canonical_dividend"
ETF_RECEIPT = ASSETS/"wave5/latest_02/receipt.json"
OPTIONS = ASSETS/"wave14/CBOE_SPY_TWO_SNAPSHOT_INPUT.json"
OPTION_LEDGER = HERE.parent/"wave4/moderator_wave14_canonical_1539/round_trip.sqlite3"
OPTION_REPORT = ASSETS/"wave14/moderator_canonical_1539/actual_04_report.json"
STOCK = HERE.parent/"wave29/actual_binding_receipt.json"
SPY = "SHARADAR:118691"
SPY_CALL = "OSI:SPY   230915C00440000"
ETF_DAY = "2021-07-30"

sys.path[:0] = [str(PROJECT/"03_风控与交易执行/V1.2自有模拟"),str(HERE.parent/"wave4"),
                str(LANES/"portal"),str(ASSETS/"wave12"),str(LANES/"execution/wave24")]
import historical_portfolio
import option_replay
from performance import document, instant, money, timestamp
from report_spy_pair import project as rebuild_option_report
from spy_close_evidence import reviewed_pair
from verify_spy_20230822 import raw_spy_rows


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream,"sha256").hexdigest()


def checks(label, action, reason):
    try:
        action()
    except ValueError as error:
        assert str(error)==reason,(label,str(error))
        return {"name":label,"status":"REJECTED","reason":str(error)}
    raise AssertionError(label)


def require(valid, reason):
    if not valid:
        raise ValueError(reason)


def etf_mark(source, state, known):
    require(instant(source["source_archive_received_at"])<=instant(known),"ETF_CLOSE_SOURCE_NOT_YET_RECEIVED")
    require(source["stable_security"]==SPY and set(state["positions"])=={SPY},"ETF_CLOSE_PERMANENT_ID_OR_POSITION_MISMATCH")
    require(state["kind"]=="settle" and state["as_of"]==source["observed_at"],"ETF_CLOSE_NATIVE_EVENT_OR_CLOCK_MISMATCH")
    require(source["price_basis"]=="split_normalized_daily_close" and Decimal(state["marks"][SPY])==Decimal(source["mark"]),
            "ETF_CLOSE_PRICE_OR_BASIS_MISMATCH")
    return True


def validate_etf(output, protected):
    terms, receipt = read(SPY_PACK),read(ETF_RECEIPT)
    protected.extend((SPY_PACK,ETF_RECEIPT,ETF/"receipt.json",ETF/"hold_through_pay.json",
                      ETF/"etf.sqlite3",ETF/"canonical_04/native_03_04_report.json"))
    identity = terms["instrument"]
    assert terms["scope"]=="historical_research_only" and terms["can_create_execution_target"] is False
    assert (identity["instrument_id"],identity["isin"],identity["listing_mic"],identity["share_unit"])==(
        SPY,"US78462F1030","ARCX","one_fund_share")
    quote, = [row for row in terms["opening_references"] if row["session_date"]==ETF_DAY]
    source = receipt["evidence"]["known_vendor_receipts"]["funds"]
    raw_path = PROJECT/source["path"]
    normalized_ref = terms["input_bindings"]["normalized_quotes"]
    normalized = Path(normalized_ref["path"])
    vendor_manifest = raw_path.parent.parent/"download_manifest.json"
    identity_ref = terms["input_bindings"]["normalized_identity"]
    identity_path = Path(identity_ref["path"])
    protected.extend((raw_path,normalized,identity_path,vendor_manifest,raw_path.parent.parent/"DATA_HANDOFF.md"))
    receipt_row, = [row for row in read(vendor_manifest)["tables"] if row["table"]=="funds"]
    assert sha(vendor_manifest)==receipt["funds_manifest_sha256"] and receipt_row["status"]=="DOWNLOADED"
    assert (receipt_row["completed_at"],receipt_row["sha256"],receipt_row["bytes"])==(
        source["completed_at"],source["sha256"],raw_path.stat().st_size)
    assert sha(identity_path)==identity_ref["sha256"]
    current_row, = pq.read_table(identity_path,filters=[("table","=","funds"),("permaticker","=","118691")]).to_pylist()
    assert (current_row["ticker"],current_row["exchange"],current_row["category"],current_row["cusips"])==(
        "SPY","NYSEARCA","ETF",identity["cusip"])
    assert sha(raw_path)==source["sha256"] and sha(normalized)==normalized_ref["sha256"]
    local_csv, = raw_spy_rows(raw_path,{ETF_DAY})
    row, = pq.read_table(normalized,filters=[("ticker","=","SPY"),("date","=",ETF_DAY)]).to_pylist()
    assert row==local_csv and quote["source_first_available_at"] is None and quote["checked_close_factor"] in ("1",1)
    assert Decimal(quote["raw_close_price"])==Decimal(row["closeunadj"])==Decimal(row["close"])
    assert Decimal(row["closeadj"])!=Decimal(row["close"])
    assert instant(quote["session_close_at"])==instant("2021-07-30T20:00:00Z")

    bin_copy = output/"etf_original_readonly_copy.sqlite3"
    shutil.copyfile(ETF/"etf.sqlite3",bin_copy)
    control = read(ETF/"receipt.json")["results"]["hold_through_pay"]
    packet = read(ETF/"hold_through_pay.json")
    book = historical_portfolio.load_book(bin_copy,control["run_id"])
    assert book["events"]==historical_portfolio.events_for(packet)
    assert packet["source_bindings"]["sha256"]==normalized_ref["sha256"]
    settled, sold = book["events"][-2:]
    period = packet["periods"][-1]
    assert settled["event_upper_seq"]==8 and sold["event_upper_seq"]==9
    assert settled["as_of"]==sold["as_of"]==period["close_at"] and sold["kind"]=="liquidate" and not sold["positions"]
    expected_marks_ref = historical_portfolio.hash_body(
        [normalized_ref["sha256"],period["close_at"],period["close_prices"],packet["research_report_sha256"]])
    assert expected_marks_ref==period["close_ref"]==settled["marks_ref"]
    mark_source = {"stable_security":SPY,"price_basis":"split_normalized_daily_close","mark":row["close"],
                   "observed_at":period["close_at"],"source_archive_received_at":timestamp(source["completed_at"])}
    ready = mark_source["source_archive_received_at"]
    assert etf_mark(mark_source,settled,ready)
    nav = Decimal(settled["cash"])+Decimal(settled["positions"][SPY])*Decimal(row["close"])
    assert money(nav)==money(Decimal(settled["nav_exact"]))
    assert Decimal(settled["cash_receivables_total"])==0
    postings = settled["dividend_postings"]
    assert len(postings)==1 and postings[0]["stage"]=="pay" and Decimal(postings[0]["cash_credit"])==Decimal("321.63")
    final = read(ETF/"canonical_04/native_03_04_report.json")
    assert final["formal_portal_asset_packet_or_catalog_admitted"] is False
    assert final["publication"]["run_id"] != "history-"+control["run_id"]
    assert control["closing_nav"]==money(Decimal(sold["nav_exact"]))
    negatives = [
        checks("ETF_HISTORICAL_CLOSE_BEFORE_FUND_ZIP_RECEIPT",lambda:etf_mark(mark_source,settled,mark_source["observed_at"]),
               "ETF_CLOSE_SOURCE_NOT_YET_RECEIVED"),
        checks("ETF_ONE_MICROSECOND_BEFORE_ACTUAL_RECEIPT",
               lambda:etf_mark(mark_source,settled,timestamp((instant(ready)-timedelta(microseconds=1)).isoformat())),
               "ETF_CLOSE_SOURCE_NOT_YET_RECEIVED"),
        checks("ETF_TOTAL_RETURN_SERIES_REJECTED",
               lambda:etf_mark({**mark_source,"mark":row["closeadj"],"price_basis":"dividend_total_return_research"},settled,ready),
               "ETF_CLOSE_PRICE_OR_BASIS_MISMATCH"),
        checks("ETF_SAME_TIMESTAMP_AFTER_LIQUIDATION_REJECTED",lambda:etf_mark(mark_source,sold,ready),
               "ETF_CLOSE_PERMANENT_ID_OR_POSITION_MISMATCH"),
        checks("ETF_ADJACENT_04_REPORT_IS_DIFFERENT_RUN",
               lambda:require(final["publication"]["run_id"]=="history-"+control["run_id"],"ETF_REPORT_RUN_BINDING_MISMATCH"),
               "ETF_REPORT_RUN_BINDING_MISMATCH"),
    ]
    assert sha(bin_copy)==sha(ETF/"etf.sqlite3")
    return {
        "asset_class":"ETF","instrument_id":SPY,"isin":identity["isin"],"listing_mic":"ARCX",
        "business_session":ETF_DAY,"valuation_as_of":settled["as_of"],"source_archive_received_at":ready,
        "source_first_market_available_at":None,"historical_contemporaneous_project_receipt":None,
        "source_raw_zip_sha256":source["sha256"],"normalized_funds_sha256":normalized_ref["sha256"],
        "normalized_raw_ledger_mark_exactly_equal":True,"mark_basis":"split_normalized_daily_close",
        "binding_to_native_marks_ref":expected_marks_ref,
        "ledger_id":settled["ledger_id"],"run_id":control["run_id"],"event_upper_seq":settled["event_upper_seq"],
        "same_timestamp_liquidation_excluded_from_valuation_snapshot":sold["ledger_id"],
        "held_shares":settled["positions"][SPY],"post_payment_open_receivable_usd":"0.00",
        "modeled_payment_posting_usd":postings[0]["cash_credit"],"modeled_03_close_nav":money(nav),
        "original_same_run_03_after_liquidation_nav":control["closing_nav"],
        "different_04_fixture_run_not_attached":final["publication"]["run_id"],
        "current_ledger_readback_at":timestamp(datetime.now(timezone.utc).isoformat()),
        "benchmark_for_this_checkpoint":None,
        "benchmark_note":"SPY shares are the held instrument. An independent S&P 500 benchmark and comparable receipt clock require a separate approved series.",
        "scope":"approved_local_historical_quote_and_research_model_ledger",
        "formal_daily_close":False,"actual_broker_fill_or_cash":None,"negative_controls":negatives,
    }


def option_contract(contract, chosen):
    require(chosen["input_contract"]==contract and chosen["underlying"]==SPY
            and chosen["settlement_type"]=="physical_etf_shares" and chosen["premium_usd_per_quoted_point"]==100,
            "OPTION_CONTRACT_OR_MULTIPLIER_MISMATCH")
    return True


def validate_option(output, protected):
    package = read(OPTIONS)
    audit_report = read(OPTION_REPORT)
    archive = Path(package["archive"]["path"])
    layout = Path(package["layout"]["path"])
    protected.extend((OPTIONS,OPTION_LEDGER,OPTION_REPORT,archive,layout))
    assert sha(archive)==package["archive"]["sha256"] and sha(layout)==package["layout"]["sha256"]
    assert package["scope"]=="historical_option_research_simulation" and package["formal_admission"] is False
    assert option_contract(SPY_CALL,package["instrument"])
    chosen = package["instrument"]
    count = 0
    left, right = package["quote_sequence"]
    with ZipFile(archive) as source:
        for member in package["same_archive_two_csv_views"]:
            raw = source.read(member["member"])
            assert sha256(raw).hexdigest()==member["member_sha256"]
            selected, = [r for r in csv.DictReader(io.StringIO(raw.decode()))
                         if r["root"]=="SPY" and r["expiration"]=="2023-09-15" and r["quote_date"]==package["quote_date"]
                         and r["option_type"]=="C" and Decimal(r["strike"])==Decimal("440")]
            for quote,suffix in ((left,"1545"),(right,"eod")):
                assert (Decimal(selected[f"bid_{suffix}"]), Decimal(selected[f"ask_{suffix}"]),
                        int(selected[f"bid_size_{suffix}"]),int(selected[f"ask_size_{suffix}"])) == (
                        Decimal(quote["bid_usd_per_point"]),Decimal(quote["ask_usd_per_point"]),
                        quote["bid_size_contracts"],quote["ask_size_contracts"])
            count += 1
    target = output/"option_original_readonly_copy.sqlite3"
    shutil.copyfile(OPTION_LEDGER,target)
    book = option_replay.snapshot(target,"spy")
    native = reviewed_pair(book["terms"],check_archive=True)
    assert native==book["same_day_close"] and native["eod_quote"]==right
    initial, opened, marked, closed = book["events"]
    assert [event["kind"] for event in book["events"]]==["initial_cash","open","mark","close"]
    assert opened["contracts_open"]==marked["contracts_open"]==1 and closed["contracts_open"]==0
    quote_hash = option_replay.hash_body(right)
    assert closed["detail"]["quote_hash"]==quote_hash
    assert marked["detail"]["marked_from_quote_at_utc"]==timestamp(left["market_observation_utc"])
    assert closed["detail"]["modeled_exit_cut_at_utc"]==timestamp(package["model_valuation_cutoff_utc"])
    mid = (Decimal(left["bid_usd_per_point"])+Decimal(left["ask_usd_per_point"]))/2
    multiplier = Decimal(chosen["premium_usd_per_quoted_point"])
    assert Decimal(marked["option_mark_cents"])/100==mid*multiplier
    assert Decimal(closed["detail"]["premium_cents"])/100==Decimal(right["bid_usd_per_point"])*multiplier
    assert right["market_observation_utc"] is right["historical_project_received_at_utc"] is None
    assert closed["detail"]["market_observation_utc"] is closed["detail"]["actual_cash_settled_at_utc"] is None
    rebuilt = rebuild_option_report(PROJECT,target)
    assert rebuilt==audit_report and sha(target)==sha(OPTION_LEDGER)
    negatives = [
        checks("OPTION_REJECTS_UNDERLYING_AS_CONTRACT",lambda:option_contract(SPY,chosen),
               "OPTION_CONTRACT_OR_MULTIPLIER_MISMATCH"),
        checks("OPTION_REJECTS_SPX_AS_SAME_CONTRACT",lambda:option_contract("OSI:SPX   230915C04490000",chosen),
               "OPTION_CONTRACT_OR_MULTIPLIER_MISMATCH"),
        checks("OPTION_REJECTS_UNVERIFIED_CONTRACT_MULTIPLIER",lambda:option_contract(SPY_CALL,{**chosen,"premium_usd_per_quoted_point":10}),
               "OPTION_CONTRACT_OR_MULTIPLIER_MISMATCH"),
        checks("OPTION_NO_ACTUAL_EOD_TIMESTAMP_OR_CONCURRENT_RECEIPT",
               lambda:require(right["market_observation_utc"] and right["historical_project_received_at_utc"],
                              "OPTION_EOD_OBSERVATION_OR_RECEIPT_UNPROVED"),"OPTION_EOD_OBSERVATION_OR_RECEIPT_UNPROVED"),
    ]
    return {
        "asset_class":"option","contract_id":SPY_CALL,"underlying":SPY,"right":"call",
        "expiry":chosen["expiry"],"multiplier_usd_per_quoted_point":100,"deliverable_model":"standard_100_SPY_shares",
        "series_level_individual_OCC_deliverable_receipt":None,
        "same_archive_raw_member_matches":count,"archive_sha256":package["archive"]["sha256"],
        "local_bound_package_materialized_at":timestamp(package["local_materialized_at_utc"]),
        "historical_project_receipt_at":None,"eod_exact_mark_observed_at":None,
        "native_1545_midpoint_mark_at":timestamp(left["market_observation_utc"]),
        "native_1545_mark_ledger_id":marked["ledger_id"],"native_1545_mark_event_upper":marked["event_seq"],
        "eod_model_cutoff":native["model_valuation_cutoff_utc"],"eod_quote_use":"modeled_exit_bid",
        "eod_native_close_event_upper":closed["event_seq"],"eod_native_close_ledger_id":closed["ledger_id"],
        "eod_native_quote_sha256":quote_hash,"close_local_recorded_at":closed["detail"]["local_recorded_at_utc"],
        "modeled_04_closing_nav":rebuilt["report"]["closing_nav"],
        "modeled_04_first_input_complete_at":rebuilt["report"]["first_input_complete_at"],
        "live_option_position_at_EOD_after_modeled_close":0,"actual_fill_or_cleared_cash":None,
        "benchmark_for_this_checkpoint":None,
        "benchmark_note":"The underlying SPY identifies the ETF deliverable but its price cannot mark this option. SPX SET is a separate expiry settlement source.",
        "scope":"approved_local_Cboe_demonstration_quotes_and_research_model_ledger",
        "formal_daily_close":False,"negative_controls":negatives,
    }


def verify_spx_expiry_boundary(output, protected):
    root = HERE.parent/"wave4/run"
    evidence_path, sqlite_path = root/"evidence.json", root/"option_research.sqlite3"
    evidence = read(evidence_path)
    terms = evidence["cases"]["spx"]
    reference = terms["cash_settlement_reference"]
    source = evidence["source_bindings"]["SET_History.csv"]
    source_path = PROJECT/source["path"]
    protected.extend((evidence_path,sqlite_path,source_path))
    assert sha(source_path)==source["sha256"]
    with source_path.open(newline="") as stream:
        row, = [row for row in csv.DictReader(stream) if row["DATE"]=="09/15/2023"]
    assert Decimal(row["SET"])==Decimal(reference["value"]) and reference["symbol"]=="SET"
    local = output/"spx_original_readonly_copy.sqlite3"
    shutil.copyfile(sqlite_path,local)
    spx = option_replay.snapshot(local,"spx")
    expiry, paid = spx["events"][-2:]
    assert terms["instrument_id"]=="OSI:SPX   230915C04490000" and terms["settlement_type"]=="cash_standard_am_set"
    assert expiry["kind"]=="expiry" and expiry["detail"]["settlement_reference"]==reference
    assert paid["kind"]=="cash_delivery" and paid["business_date"]==reference["cash_value_date"]
    cash_usd = max(Decimal(row["SET"])-Decimal(terms["strike"]),Decimal(0))*terms["premium_multiplier_usd"]
    assert Decimal(expiry["receivable_delta_cents"])/100==cash_usd and sha(local)==sha(sqlite_path)
    return {
        "instrument_id":terms["instrument_id"],"price_source_kind":"official_special_opening_quotation",
        "settlement_method":"standard_am_cash","settlement_value_date":reference["cash_value_date"],
        "historical_publication_at":reference["historical_publication_at_utc"],"source_sha256":source["sha256"],
        "native_model_expiry_ledger_id":expiry["ledger_id"],"modeled_receivable_usd":money(cash_usd),
        "daily_eod_option_mark":None,"actual_cleared_cash":None,"formal_daily_close":False,
    }


if __name__=="__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"",".",".."} and Path(leaf).name==leaf
    out = HERE/leaf
    out.mkdir()
    paths = [STOCK,Path(historical_portfolio.__file__),Path(option_replay.__file__)]
    stock = read(STOCK)
    assert stock["storage_profile"]=="licensed_local_observation" and len(stock["revisions"])==4
    etf = validate_etf(out,paths)
    option = validate_option(out,paths)
    spx = verify_spx_expiry_boundary(out,paths)
    evidence = {"stock":{"prior_approved_05_batch_sha256":sha(STOCK),"row_count":len(stock["revisions"]),
                        "benchmark":None,"scope":"reference_to_existing_05_evidence_only"},
                "etf":etf,"option":option,"spx_expiry_separate":spx,
                "inputs_sha256":{str(path):sha(path) for path in paths}}
    (out/"verification.json").write_text(json.dumps(evidence,ensure_ascii=False,indent=2)+"\n")
    count = len(etf["negative_controls"])+len(option["negative_controls"])
    print(f"Matched SPY ETF native EOD settle and SPY option native midpoint plus EOD model exit; {count} explicit negative controls")
