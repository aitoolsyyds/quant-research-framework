"""Build an isolated 04 research report from the two sealed SPY ETF close cuts."""
import csv
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import gzip
from hashlib import file_digest, sha256
import json
from zoneinfo import ZoneInfo

from .admitted import PROJECT, ledger_tools
from historical_portfolio import events_for, hash_body, load_book
from performance import build_report, document, instant, money, require, timestamp


CASE = "spy-etf-close-20210730"
SCOPE = "isolated_research_preview_only"
REPORT_SCOPE = "isolated_etf_historical_close_research"
FUND = "SHARADAR:118691"
REVIEW_PATH = PROJECT/"05_数据与运行支撑/项目地图/V1.2并行分派/research/wave31/ETF_CLOSE_REVIEW.json"
REVIEW_SHA = "8d4323c8dd5c8de342f5540c04b7c31441f9275f3c5646734304bb0c4dfad679"
MARK_BASIS = "split_normalized_daily_close"
FUND_COLUMNS = ["ticker", "date", "close", "closeunadj", "closeadj", "lastupdated"]


def read_bound(path, expected):
    require(path.resolve().is_relative_to(PROJECT.resolve()),"ETF_CLOSE_ARTIFACT_PATH_MISMATCH")
    payload = path.read_bytes()
    require(sha256(payload).hexdigest()==expected,"ETF_CLOSE_ARTIFACT_HASH_MISMATCH")
    return payload


def source(ref):
    path = PROJECT/ref["path"]
    return path, read_bound(path,ref["sha256"])


def bound_calendar(ref, arca, window):
    source(arca["calendar_archive"])
    left, right = (date.fromisoformat(cut[:10]) for cut in window)
    closed_or_early = set(arca["closed_or_early_close_dates_2021"])
    core_close = time.fromisoformat(arca["regular_core_close"])
    zone = ZoneInfo(arca["timezone"])
    require(arca["listing_mic"]=="ARCX" and right-left==timedelta(days=1)
            and all(day.year==2021 and day.weekday()<5 and day.isoformat() not in closed_or_early
                    for day in (left,right))
            and all(datetime.combine(day,core_close,zone)==instant(cut)
                    for day,cut in zip((left,right),window,strict=True)),
            "ETF_CLOSE_NYSE_ARCA_SCHEDULE_MISMATCH")

    _, payload = source(ref)
    rows = list(csv.DictReader(gzip.decompress(payload).decode().splitlines()))
    dates = [point[:10] for point in window]
    indices = [next(i for i,row in enumerate(rows) if row["session_date"]==day) for day in dates]
    require(indices[1]==indices[0]+1 and [timestamp(rows[i]["close"].replace(" ", "T", 1)) for i in indices]==window,
            "ETF_CLOSE_CALENDAR_SESSION_MISMATCH")
    return ref["sha256"]


def funds_days(ref, dates):
    import pyarrow.parquet as pq

    path = (PROJECT/ref["path"]).resolve()
    require(path.is_relative_to(PROJECT.resolve()),"ETF_CLOSE_ARTIFACT_PATH_MISMATCH")
    with path.open("rb") as stream:
        require(file_digest(stream,"sha256").hexdigest()==ref["sha256"],"ETF_CLOSE_ARTIFACT_HASH_MISMATCH")
        stream.seek(0)
        data = pq.read_table(stream,columns=FUND_COLUMNS,use_threads=False,pre_buffer=False,
                             filters=[("ticker","=","SPY"),("date","in",dates)]).to_pylist()
    require(len(data)==2 and {row["date"] for row in data}==set(dates),"ETF_CLOSE_QUOTE_SESSION_MISSING")
    return {row["date"]:row for row in data}


def create_marks(window, rows):
    return [{"instrument_id":FUND,"as_of":at,"price_basis":MARK_BASIS,"price":rows[at[:10]]["close"]}
            for at in window]


def validate_marks(window, marks, rows, checkpoints):
    require(len(marks)==len(window)==len(checkpoints)==2,"ETF_CLOSE_TWO_CHECKPOINTS_REQUIRED")
    for at, mark, checkpoint in zip(window,marks,checkpoints,strict=True):
        require(mark["instrument_id"]==FUND and set(checkpoint["positions"])=={FUND}
                and Decimal(checkpoint["positions"][FUND])>0,"ETF_CLOSE_NATIVE_HOLDING_MISSING")
        daily = rows[at[:10]]
        require(mark["as_of"]==at and mark["price_basis"]==MARK_BASIS
                and Decimal(mark["price"])==Decimal(daily["close"])==Decimal(daily["closeunadj"])
                and Decimal(daily["closeadj"])!=Decimal(daily["close"]),
                "ETF_CLOSE_PRICE_BASIS_OR_MARK_MISMATCH")


def collect():
    review = json.loads(read_bound(REVIEW_PATH,REVIEW_SHA))
    require(review["case_id"]==CASE and review["scope"]==REPORT_SCOPE and review["instrument_id"]==FUND,
            "ETF_CLOSE_REVIEW_SCOPE_MISMATCH")
    _, archive = source(review["received"])
    receipt = json.loads(archive)
    _, audited = source(review["wave30"])
    old = json.loads(audited)["etf"]
    _, instrument_bytes = source(review["identity_scope"])
    verified_fund = json.loads(instrument_bytes)
    id_row = verified_fund["instrument"]
    require(verified_fund["scope"]=="historical_research_only" and verified_fund["can_create_execution_target"] is False
            and (id_row["instrument_id"],id_row["listing_mic"],id_row["isin"])==(FUND,"ARCX","US78462F1030")
            and verified_fund["input_bindings"]["normalized_quotes"]["sha256"]==review["funds"]["sha256"],
            "ETF_CLOSE_SOURCE_IDENTITY_OR_PERMISSION_MISMATCH")
    require(old["run_id"]==review["source_run_id"] and old["ledger_id"]==review["last_ledger_id"]
            and old["valuation_as_of"]==review["window"][-1] and old["event_upper_seq"]==8
            and old["historical_contemporaneous_project_receipt"] is None and old["formal_daily_close"] is False,
            "ETF_CLOSE_PREVIOUS_SOURCE_BINDING_MISMATCH")
    raw_manifest = receipt["evidence"]["known_vendor_receipts"]["funds"]
    received_at = timestamp(raw_manifest["completed_at"])
    require(received_at==old["source_archive_received_at"] and raw_manifest["sha256"]==old["source_raw_zip_sha256"]
            and old["normalized_funds_sha256"]==review["funds"]["sha256"],
            "ETF_CLOSE_RAW_SOURCE_RECEIPT_MISMATCH")
    path, _ = source(review["sqlite"])
    _, packet_bytes = source(review["packet"])
    packet = json.loads(packet_bytes)
    book = load_book(path,review["source_run_id"])
    require(book["events"]==events_for(packet),"ETF_CLOSE_NATIVE_CHAIN_MISMATCH")
    _, verify = ledger_tools()
    verify(book)
    config = book["config"]
    require(config==packet["config"] and config["asset_class"]=="ETF" and config["currency"]=="USD"
            and config["fee_bps"]==10 and bool(config["account_id"]) and bool(config["strategy_id"]),
            "ETF_CLOSE_ACCOUNT_STRATEGY_OR_FEES_MISMATCH")
    previous_cut, current_cut = review["window"]
    previous = next(row for row in reversed(book["events"]) if instant(row["as_of"])<=instant(previous_cut))
    current, final = book["events"][-2:]
    require(previous["event_upper_seq"]==7 and previous["kind"]=="rebalance" and instant(previous["as_of"])<instant(previous_cut)
            and current["event_upper_seq"]==8 and current["kind"]=="settle" and current["as_of"]==current_cut
            and current["ledger_id"]==review["last_ledger_id"] and final["event_upper_seq"]==9
            and final["kind"]=="liquidate" and final["as_of"]==current_cut and not final["positions"],
            "ETF_CLOSE_NATIVE_CARRY_SETTLE_LIQUIDATE_MISMATCH")
    period = packet["periods"][-1]
    require(current["marks_ref"]==period["close_ref"]==hash_body([review["funds"]["sha256"],current_cut,
                                                                period["close_prices"],packet["research_report_sha256"]])
            and packet["source_bindings"]["sha256"]==review["funds"]["sha256"],"ETF_CLOSE_NATIVE_MARK_REF_MISMATCH")
    due = Decimal(previous["cash_receivables_total"])
    payable, = current["dividend_postings"]
    receivable_id = payable["event_id"]
    credit = Decimal(payable["cash_credit"])
    require(previous["positions"]==current["positions"] and Decimal(previous["fees_to_date"])==Decimal(current["fees_to_date"])
            and due>0 and payable["stage"]=="pay" and -Decimal(payable["receivable_change"])==due
            and {key:Decimal(value) for key,value in previous["cash_receivables"].items()}=={receivable_id:due}
            and not current["cash_receivables"]
            and Decimal(current["cash_receivables_total"])==0 and Decimal(current["cash"])-Decimal(previous["cash"])==credit
            and credit-due==Decimal(payable["rounding_delta"])
            and Decimal(final["fees_to_date"])>Decimal(current["fees_to_date"]),
            "ETF_CLOSE_DIVIDEND_OR_LIQUIDATION_ACCOUNTING_MISMATCH")
    calendar_sha = bound_calendar(review["calendar"],review["nyse_arca"],review["window"])
    rows = funds_days(review["funds"],[time[:10] for time in review["window"]])
    marks = create_marks(review["window"],rows)
    validate_marks(review["window"],marks,rows,(previous,current))
    require(Decimal(marks[1]["price"])==Decimal(current["marks"][FUND]),"ETF_CLOSE_NATIVE_MARK_VALUE_MISMATCH")
    now_known = max(received_at,old["current_ledger_readback_at"],key=instant)
    require(instant(current_cut)<instant(received_at)<=instant(now_known),"ETF_CLOSE_ACTUAL_INTAKE_CLOCK_MISMATCH")
    return review, book, (previous,current,final), marks, (received_at,now_known), calendar_sha


def prepare():
    review, book, (previous,current,final), marks, (received,known), calendar_sha = collect()
    report_inputs, _ = ledger_tools()
    policy = report_inputs(book,known)
    prefix = document({"run_id":review["source_run_id"],"config":book["config"],"events":book["events"][:9]})[1]
    valuations, checkpoints = [], []
    for at, event, market_mark, kind in (
        (review["window"][0],previous,marks[0],"carried_prior_close"),
        (review["window"][1],current,marks[1],"settle"),
    ):
        qty = event["positions"][FUND]
        mark_ref = document([review["funds"]["sha256"],market_mark])[1]
        positions = [{"instrument_id":FUND,"quantity":qty,
                      "mark":{"price":market_mark["price"],"as_of":at,"available_at":received,"ref":mark_ref}}]
        for event_id, due in event["cash_receivables"].items():
            positions.append({"instrument_id":"receivable:"+event_id,"quantity":"1","kind":"cash_receivable",
                              "mark":{"price":due,"as_of":at,"available_at":known,"ref":event["ledger_id"]}})
        valuations.append({"as_of":at,"available_at":known,"event_upper_seq":event["event_upper_seq"],
                           "cash":event["cash"],"fees_to_date":event["fees_to_date"],"positions":positions})
        checkpoints.append({"event_upper_seq":event["event_upper_seq"],"ledger_id":event["ledger_id"],
                            "kind":kind,"native_kind":event["kind"],"business_date":at[:10],
                            "source_event_time":event["as_of"],"valuation_cut":at,"available_cash":event["cash"],
                            "receivable_exact":event["cash_receivables_total"],"position_quantity":qty,
                            "unit_multiplier":1,"cumulative_fees":event["fees_to_date"],"mark_binding_sha256":mark_ref})
    ledger = {**policy,"scope":REPORT_SCOPE,"source_ledger_id":current["ledger_id"],"source_ledger_sha256":prefix,
              "valuation_basis":"two_historical_split_normalized_etf_closes_with_separate_receivables",
              "valuations":valuations,
              "execution_assumptions":{**policy["execution_assumptions"],
                    "formal_admission":False,"historical_project_receipt_at":None,"actual_broker_cash_at":None,
                    "excluded_same_clock_liquidation_ledger_id":final["ledger_id"]}}
    report = build_report(ledger)
    require(report["closing_nav"]==money(Decimal(current["nav_exact"])) and report["fees"]=="0.00"
            and report["event_upper_seq"]==8 and report["first_input_complete_at"]==known
            and all(b["status"]=="missing" for b in report["benchmarks"].values()),
            "ETF_CLOSE_04_REPORT_RECONCILIATION_MISMATCH")
    return {"case":CASE,"scope":SCOPE,"report":report,"checkpoints":checkpoints,
            "evidence":{"instrument_id":FUND,"source_run_id":review["source_run_id"],
                        "source_ledger_id":current["ledger_id"],"source_prefix_sha256":prefix,
                        "strategy_id":book["config"]["strategy_id"],"account_id_sha256":document(book["config"]["account_id"])[1],
                        "funds_snapshot_sha256":review["funds"]["sha256"],
                        "market_calendar":{"listing_mic":"ARCX","core_close_eastern":"16:00:00",
                                           "exception_notice_sha256":review["nyse_arca"]["calendar_archive"]["sha256"],
                                           "exception_notice_url":review["nyse_arca"]["calendar_url"],
                                           "regular_hours_url":review["nyse_arca"]["core_hours_url"],
                                           "xnas_cross_check_sha256":calendar_sha},
                        "review_sha256":REVIEW_SHA,"source_archive_received_at":received,
                        "local_reconciled_inputs_available_at":known,"historical_project_intake_at":None,
                        "valuation_quantity_unit":"one ETF fund share","model_policy_fee_bps":10,
                        "modeled_pay_cash_credit_usd":current["dividend_postings"][0]["cash_credit"],
                        "same_cutoff_liquidation_not_used":{"event_upper_seq":9,"ledger_id":final["ledger_id"],
                                                          "fees_to_date":final["fees_to_date"]},
                        "current_formal_etf_run_id":None}}
