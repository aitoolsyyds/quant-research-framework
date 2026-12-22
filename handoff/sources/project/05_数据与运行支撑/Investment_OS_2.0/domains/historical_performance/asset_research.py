"""Consume sealed 04 asset projections in a separate local research preview."""
import argparse
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3
import sys

from . import asset_unit_claim, physical_terminal_preview
from .admitted import CONTROL, PROJECT, managed_database
from history import PortalHistory
from performance import build_report, document, instant, money, require, timestamp


SCOPE = "isolated_research_preview_only"
REPORT_SCOPE = "isolated_asset_history_acceptance"
CATALOG = Path(__file__).with_name("asset_research_sources.json")
CATALOG_SHA256 = "54efce6da775f0d890b16c7116eb865ba154a47d45c1553466d3d4f09e8f1ff4"
OCTOBER_CASE = "spx-20231020-put"
OCTOBER_CATALOG = CATALOG.with_name("asset_research_spx_oct.json")
OCTOBER_CATALOG_SHA256 = "418d0936bc3b40a955dd3f140fcf32993fe94b56ef9a615eeb432aec5e702ef2"
OCTOBER_REPORT_SCOPE = "isolated_option_historical_research"
SPY_SAME_DAY_CASE = "spy-option-same-day"
SPY_SAME_DAY_CATALOG = CATALOG.with_name("asset_research_spy_same_day.json")
SPY_SAME_DAY_CATALOG_SHA256 = "73c2bb6e05f6ce83a686da9c42b73dd147c9f77b40c8ab8dfca0ca0d90e2ffb2"
SPY_SAME_DAY_REPORT_SCOPE = "isolated_spy_option_same_day_model"
ETF_CLOSE_CASE = "spy-etf-close-20210730"
ETF_CLOSE_REPORT_SCOPE = "isolated_etf_historical_close_research"
CASE_CATALOGS = {
    OCTOBER_CASE: (OCTOBER_CATALOG, OCTOBER_CATALOG_SHA256, OCTOBER_REPORT_SCOPE),
    SPY_SAME_DAY_CASE: (SPY_SAME_DAY_CATALOG, SPY_SAME_DAY_CATALOG_SHA256, SPY_SAME_DAY_REPORT_SCOPE),
}
MERGER_PREFIX = "cash-merger-"
MERGER_FOLLOWUP = ("NHLD", "BEAT1", "TNAV", "CBMG", "CPAH", "VIE", "UROV", "OTEL", "PAND")
MERGER_CASES = {MERGER_PREFIX + ticker.lower(): ticker
                for ticker in ("ACIA", "EIGI", "CLCT", "VRTU", "PRGX", "OXFD", *MERGER_FOLLOWUP)}
MERGER_REPORT_SCOPE = "historical_research_only"
MERGER_ROOT = Path("05_数据与运行支撑/项目地图/V1.2并行分派/execution/wave25/accepted")
MERGER_SQLITE_SHA = "ad688e483eb5ff2e08eba03eee3484e646b5f90c9fc86374c6f07dfe4ce8592d"
MERGER_METADATA_SHA = "58608a89c5b95b030b5e2a09ca5f3361f9f76b1d52aefb73748bb72163001a38"
MERGER_REVIEW = {
    "path": str(MERGER_ROOT.parent / "moderator_canonical_1615/CANONICAL_READBACK.json"),
    "sha256": "8996fa896e393a2be2c76b4e50308df384a8ac38b961bcd054e30b91c745854d",
}
MERGER_FOLLOWUP_ROOT = MERGER_ROOT.parent.with_name("wave26")
MERGER_FOLLOWUP_CANONICAL = MERGER_FOLLOWUP_ROOT / "moderator_canonical/canonical"
MERGER_FOLLOWUP_DATABASE = {
    "path": str(MERGER_FOLLOWUP_CANONICAL / "ledger.sqlite3"),
    "sha256": "9dccd1b53257477179ef9a950b2fe33d700a283e63732b50c475fd6909261eb9",
}
MERGER_FOLLOWUP_REVIEW = {
    "path": str(MERGER_FOLLOWUP_CANONICAL / "verification.json"),
    "sha256": "1d0353f82bd9d8e5977c92c785c61cc676d339e539763e3d873346ff868c9d77",
}
MERGER_FOLLOWUP_METADATA = {
    "path": str(MERGER_FOLLOWUP_ROOT / "accepted/verification.json"),
    "sha256": "db4ecab3cc9ceb2c96144e70271f08a5a6f28398a4bec34fdab58607987dd969",
}
EVENT_RECORD = "sealed_asset_research_preview"
MISSING = "ASSET_RESEARCH_PREVIEW_UNKNOWN"


def read_sealed(ref):
    path = PROJECT / ref["path"]
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "ASSET_RESEARCH_SOURCE_HASH_MISMATCH")
    return raw


def sealed_database(ref):
    path = PROJECT / ref["path"]
    require(not any(Path(f"{path}{suffix}").exists() for suffix in ("-wal", "-journal")),
            "ASSET_RESEARCH_SNAPSHOT_NOT_SEALED")
    read_sealed(ref)
    return path


def native_source(key, entry):
    ref = entry["sqlite"]
    db = sealed_database(ref)
    archived = json.loads(read_sealed(entry["book"]))
    research = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/research"
    reader = str(research / ("wave3" if key == "spy-etf" else "wave4"))
    if reader not in sys.path:
        sys.path.insert(0, reader)
    if key == "spy-etf":
        from etf_ledger import snapshot
        source = snapshot(db)
        scope, instrument = source["config"]["scope"], source["config"]["instrument_id"]
    else:
        from option_replay import snapshot
        source = snapshot(db, "spx" if key == "spx-cash" else "spy")
        scope, instrument = source["scope"], source["terms"]["instrument_id"]
    read_sealed(ref)
    last = source["events"][-1]
    require(source == archived and scope == entry["source_scope"] and instrument == entry["instrument_id"]
            and last["ledger_id"] == entry["source_ledger_id"]
            and last["event_seq"] == entry["event_upper_seq"], "ASSET_RESEARCH_SOURCE_BINDING_MISMATCH")
    return source


def october_source(entry):
    from historical_spx_research import SERIES, accepted_terms, load_book

    ref = entry["sqlite"]
    db = sealed_database(ref)
    series = SERIES[OCTOBER_CASE]
    terms = accepted_terms(series)
    source = load_book(db, series)
    read_sealed(ref)
    last = source["events"][-1]
    require(source == json.loads(read_sealed(entry["book"]))
            and source["scope"] == entry["source_scope"]
            and terms["instrument_id"] == last["instrument_id"] == entry["instrument_id"]
            and last["kind"] == "cash_delivery" and last["ledger_id"] == entry["source_ledger_id"]
            and last["event_upper_seq"] == entry["event_upper_seq"]
            and source["formal_admission"] is False, "ASSET_RESEARCH_SOURCE_BINDING_MISMATCH")
    return source, terms


def october_checkpoints(source, ledger, terms):
    valuations = {row["event_upper_seq"]: row for row in ledger["valuations"]}
    rows = []
    for event in source["events"]:
        seq, kind = event["event_upper_seq"], event["kind"]
        cash = Decimal(event["available_cash_cents"]).scaleb(-2)
        receivable = Decimal(event["settlement_receivable_cents"]).scaleb(-2)
        fees = Decimal(event["fees_to_date_cents"]).scaleb(-2)
        valuation = valuations.pop(seq, None)
        if kind != "open":
            mark_value = Decimal(event["option_mark_cents"]).scaleb(-2)
            positions = []
            if mark_value or receivable:
                instrument = terms["instrument_id"]
                leg_kind = "one_option_contract"
                if receivable:
                    instrument = "receivable:" + instrument
                    leg_kind = "cash_settlement_receivable"
                positions.append({"instrument_id": instrument, "quantity": "1", "kind": leg_kind,
                                  "mark": {"ref": event["ledger_id"], "as_of": event["as_of"],
                                           "available_at": event["recorded_at_utc"],
                                           "price": money(mark_value + receivable)}})
            require(valuation == {"as_of": event["as_of"], "available_at": event["recorded_at_utc"],
                                  "event_upper_seq": seq, "cash": money(cash), "positions": positions,
                                  "fees_to_date": money(fees)}, "ASSET_RESEARCH_ACCOUNTING_MISMATCH")
        else:
            require(valuation is None, "ASSET_RESEARCH_ACCOUNTING_MISMATCH")
        rows.append({"event_upper_seq": seq, "ledger_id": event["ledger_id"], "kind": kind,
                     "business_date": event["business_date"],
                     "source_event_time": terms["quote"]["observed_at_utc"] if kind in ("open", "mark") else None,
                     "modeled_event_at": event["as_of"], "local_recorded_at": event["recorded_at_utc"],
                     "valuation_cut": valuation["as_of"] if valuation is not None else None,
                     "available_cash": money(cash), "receivable_exact": money(receivable),
                     "position_quantity": event["contracts_open"], "unit_multiplier": terms["premium_multiplier_usd"],
                     "cumulative_fees": money(fees)})
    require(not valuations, "ASSET_RESEARCH_ACCOUNTING_MISMATCH")
    return rows


def asset_checkpoints(source, valuations):
    is_etf = "config" in source
    fee_cents = source["config"]["commission_cents_per_fill"] if is_etf else 0
    # The option source explicitly records zero spread booked as a fee. The frozen
    # projection additionally states zero broker and venue fees in this sample.
    if not is_etf:
        require(source["events"][1]["detail"]["spread_reduction_booked_as_fee_cents"] == 0,
                "ASSET_RESEARCH_FEE_MODEL_MISMATCH")
    by_seq = {row["event_upper_seq"]: row for row in valuations}
    rows, fees_cents = [], 0
    for event in source["events"]:
        sequence = event["event_seq"]
        valuation = by_seq.get(sequence)
        kind = event["kind"]
        if kind in ("buy", "sell"):
            fees_cents += fee_cents
        cash = Decimal(event["available_cash_cents"]).scaleb(-2)
        receivable = (Decimal(event["receivable_micros"]).scaleb(-6) if is_etf else
                      Decimal(event["settlement_receivable_cents"]).scaleb(-2))
        quantity = event["position_shares" if is_etf else "contracts_open"]
        multiplier = 1 if is_etf else source["terms"]["premium_multiplier_usd"]
        if valuation is not None:
            legs = {leg["projection_kind"]: leg for leg in valuation["positions"]}
            position = legs.pop("etf_shares" if is_etf else "one_option_contract", None)
            accrual = legs.pop("gross_dividend_receivable" if is_etf else "cash_settlement_receivable", None)
            variable = event["detail"]
            expected = (Decimal(variable["reference_price_usd" if is_etf else "mark_premium_per_unit"])
                        if quantity else None)
            require(not legs and (bool(position), bool(accrual)) == (quantity > 0, receivable > 0)
                    and Decimal(valuation["cash"]) == cash
                    and Decimal(valuation["fees_to_date"]) == Decimal(fees_cents).scaleb(-2),
                    "ASSET_RESEARCH_ACCOUNTING_MISMATCH")
            if position:
                require(Decimal(position["quantity"]) == quantity
                        and Decimal(position["mark"]["price"]) == expected * multiplier,
                        "ASSET_RESEARCH_MULTIPLIER_OR_MARK_MISMATCH")
            if accrual:
                require(Decimal(accrual["quantity"]) == 1
                        and Decimal(accrual["mark"]["price"]) == receivable,
                        "ASSET_RESEARCH_RECEIVABLE_MISMATCH")
        observed = event.get("event_at_utc") or event["detail"].get("marked_from_quote_at_utc")
        if kind == "open":
            observed = event["detail"]["modeled_entry_at_utc"]
        rows.append({"event_upper_seq": sequence, "ledger_id": event["ledger_id"], "kind": kind,
                     "business_date": event["business_date"], "source_event_time": observed,
                     "valuation_cut": valuation["as_of"] if valuation is not None else None,
                     "available_cash": money(cash), "receivable_exact": format(receivable, "f"),
                     "position_quantity": quantity, "unit_multiplier": multiplier,
                     "cumulative_fees": money(Decimal(fees_cents).scaleb(-2))})
    return rows


def spy_same_day_details(source, ledger, entry, close_receipt):
    funding, opened, marked, closed = source["events"]
    pair = source["same_day_close"]
    evidence = json.loads(read_sealed(entry["quote_evidence"]))
    first, last_quote = evidence["quote_sequence"]
    legacy = json.loads(read_sealed(entry["legacy_book"]))
    pending = legacy["events"][-1]
    multiplier = source["terms"]["premium_multiplier_usd"]
    detail = closed["detail"]
    cutoff = pair["model_valuation_cutoff_utc"]
    recorded_at = detail["local_recorded_at_utc"]
    costs = ledger["execution_assumptions"]
    require([row["kind"] for row in source["events"]] == ["initial_cash", "open", "mark", "close"]
            and all(row["business_date"] == pair["quote_date"] for row in source["events"])
            and pair["evidence_sha256"] == entry["quote_evidence"]["sha256"]
            and pair["archive_sha256"] == evidence["archive"]["sha256"]
            and last_quote == pair["eod_quote"]
            and close_receipt == {"status": "INSERTED", "event": closed}
            and ledger["cost_policy"] == "zero_assumed_commission" and detail["assumed_fees_cents"] == 0
            and costs["actual_fills"] is costs["formal_admission"] is False
            and costs["eod_model_cut_at_utc"] == cutoff and costs["local_recorded_at_utc"] == recorded_at
            and costs["eod_observation_at_utc"] is last_quote["market_observation_utc"] is None
            and costs["historical_project_received_at_utc"] is detail["historical_project_received_at_utc"] is None
            and costs["actual_cleared_cash_delivery_at_utc"] is detail["actual_cash_settled_at_utc"] is None,
            "ASSET_RESEARCH_SPY_SCOPE_OR_CLOCK_MISMATCH")
    require(legacy["terms"]["instrument_id"] == source["terms"]["instrument_id"]
            and legacy["unresolved_expiries"] == 1 and legacy["nav_usd"] is None
            and pending["kind"] == "expiry" and pending["ledger_id"] != closed["ledger_id"]
            and pending["detail"]["lifecycle_status"] == "PHYSICAL_EXPIRY_UNRESOLVED",
            "ASSET_RESEARCH_SPY_LEGACY_BINDING_MISMATCH")

    def balance(cents):
        return money(Decimal(cents).scaleb(-2))

    mark_time = first["market_observation_utc"]
    dates = (entry["window"][0], mark_time, cutoff)
    valuations = [{"as_of": at, "available_at": recorded_at, "event_upper_seq": row["event_seq"],
                   "cash": balance(row["available_cash_cents"]), "fees_to_date": "0.00", "positions": []}
                  for row, at in zip((funding, marked, closed), dates)]
    valuations[1]["positions"] = [{"instrument_id": entry["instrument_id"], "quantity": "1",
                                   "mark": {"ref": marked["ledger_id"], "as_of": mark_time,
                                            "available_at": recorded_at, "price": balance(marked["option_mark_cents"])}}]
    require(ledger["valuations"] == valuations and closed["contracts_open"] == 0
            and opened["contracts_open"] == marked["contracts_open"] == 1
            and opened["detail"]["assumed_fill_price"] == first["ask_usd_per_point"]
            and detail["assumed_fill_price"] == last_quote["bid_usd_per_point"]
            and -opened["cash_delta_cents"] == opened["detail"]["premium_cents"]
            and closed["cash_delta_cents"] == detail["premium_cents"],
            "ASSET_RESEARCH_SPY_ACCOUNTING_MISMATCH")
    rows = [{"event_upper_seq": row["event_seq"], "ledger_id": row["ledger_id"], "kind": row["kind"],
             "business_date": row["business_date"], "available_cash": balance(row["available_cash_cents"]),
             "receivable_exact": balance(row["settlement_receivable_cents"]),
             "position_quantity": row["contracts_open"], "unit_multiplier": multiplier, "cumulative_fees": "0.00"}
            for row in source["events"]]
    return rows, {
        "quote_date": pair["quote_date"], "quote_source": "Cboe Option EOD Summary · OPRA NBBO",
        "quotes": [first, last_quote], "contracts": opened["contracts_open"], "premium_multiplier_usd": multiplier,
        "starting_cash_usd": balance(funding["available_cash_cents"]),
        "opening_debit_usd": balance(-opened["cash_delta_cents"]),
        "closing_credit_usd": balance(closed["cash_delta_cents"]),
        "assumed_total_commission_usd": balance(detail["assumed_fees_cents"]),
        "modeling_cutoff_at": cutoff, "local_03_recorded_at": recorded_at,
        "historical_project_received_at": costs["historical_project_received_at_utc"],
        "actual_fills_verified": costs["actual_fills"],
        "actual_cleared_cash_delivery_at": costs["actual_cleared_cash_delivery_at_utc"],
        "formal_admission": costs["formal_admission"],
        "separate_physical_expiry": {"status": pending["detail"]["lifecycle_status"],
                                     "source_ledger_id": pending["ledger_id"],
                                     "unresolved_contracts": legacy["unresolved_expiries"]},
    }


def merger_preview(key):
    from historical_merger_registry import registered_packet
    from historical_portfolio import hash_body, load_book

    if str(CONTROL) not in sys.path:
        sys.path.insert(0, str(CONTROL))
    from verify_merger_receivable import verify_merger

    ticker = MERGER_CASES[key]
    if ticker in MERGER_FOLLOWUP:
        source_root = MERGER_FOLLOWUP_ROOT / "accepted"
        db_ref, metadata_ref, review_ref = MERGER_FOLLOWUP_DATABASE, MERGER_FOLLOWUP_METADATA, MERGER_FOLLOWUP_REVIEW
        metadata = json.loads(read_sealed(metadata_ref))
        review = json.loads(read_sealed(review_ref))
        require(review["status"] == "PASS" and review["isolated"] is False
                and review["formal_same_pool_added"] == metadata["formal_added"] == 0
                and metadata["provider_actual_cash_credits"] == 0
                and instant(metadata["local_04_available_at"]) <= instant(review["checked_at"]),
                "ASSET_RESEARCH_MERGER_SCOPE_MISMATCH")
        approvals = [row for row in review["additional_cases"] if row["ticker"] == ticker]
        require(len(approvals) == 1 and approvals[0]["settled_cash_credit"] == 0,
                "ASSET_RESEARCH_MERGER_SCOPE_MISMATCH")
        approved_run = approvals[0]["run"]
        approved_report = approvals[0]["report"]
        available_at = metadata["local_04_available_at"]
        intake_field = "actual_historical_intake_at"
    else:
        source_root = MERGER_ROOT
        db_ref = {"path": str(source_root / "ledger.sqlite3"), "sha256": MERGER_SQLITE_SHA}
        metadata_ref = {"path": str(source_root / "run_metadata.json"), "sha256": MERGER_METADATA_SHA}
        review_ref = MERGER_REVIEW
        metadata = json.loads(read_sealed(metadata_ref))
        review = json.loads(read_sealed(review_ref))
        require(review["status"] == "PASS_CANONICAL_03_AND_04" and review["formal_same_pool_added"] == 0
                and metadata["scope"] == "isolated_historical_research_no_publication",
                "ASSET_RESEARCH_MERGER_SCOPE_MISMATCH")
        approvals = [row for row in review["registrations"] if row["case"] == ticker]
        require(len(approvals) == 1 and approvals[0]["actual_broker_cash"] is False,
                "ASSET_RESEARCH_MERGER_SCOPE_MISMATCH")
        approved_run = approvals[0]["run_id"]
        approved_report = approvals[0]["report_id"]
        available_at = metadata["report_input_complete_at"]
        intake_field = "actual_project_intake_at"
    database = sealed_database(db_ref)
    folder = PROJECT / source_root / ticker
    packet = json.loads((folder / "03_packet.json").read_bytes())
    registration = registered_packet(packet)
    run_id = hash_body(packet)
    book = load_book(database, run_id)
    read_sealed(db_ref)
    require(approved_run == run_id
            and book == json.loads((folder / "03_book.json").read_bytes())
            and book["config"] == packet["config"] and book["config"]["scope"] == MERGER_REPORT_SCOPE
            and packet["evidence"]["ticker"] == ticker,
            "ASSET_RESEARCH_MERGER_BOOK_MISMATCH")
    require(verify_merger(book, require) == 1, "ASSET_RESEARCH_MERGER_ACCOUNTING_MISMATCH")
    initial, _, accrual, terminal = book["events"]
    ledger = json.loads((folder / "04_input.json").read_bytes())
    valuations = [{"as_of": row["as_of"], "available_at": available_at, "cash": row["cash"],
                   "positions": [{"instrument_id": "receivable:" + claim, "quantity": "1", "kind": "cash_receivable",
                                  "mark": {"ref": row["ledger_id"], "as_of": row["as_of"],
                                           "available_at": available_at, "price": amount}}
                                 for claim, amount in row["cash_receivables"].items()],
                   "fees_to_date": row["fees_to_date"], "event_upper_seq": row["event_upper_seq"]}
                  for row in (initial, accrual, terminal)]
    require(ledger["valuations"] == valuations and ledger["source_ledger_sha256"] == document(book)[1]
            and ledger["account_id"] == book["config"]["account_id"] and ledger["scope"] == MERGER_REPORT_SCOPE,
            "ASSET_RESEARCH_MERGER_PROJECTION_MISMATCH")
    stored_report = (folder / "04_report.json").read_bytes()
    with localcontext() as context:
        context.prec = 48
        report = build_report(ledger)
    require(report == json.loads(stored_report) and report["report_id"] == approved_report
            and terminal["ledger_id"] == registration["terminal_ledger_id"] == report["source_ledger_id"]
            and report["event_upper_seq"] == terminal["event_upper_seq"]
            and report["first_input_complete_at"] == timestamp(available_at)
            and report["execution_assumptions"]["actual_cash_receipt"] is False
            and all(row["status"] == "missing" for row in report["benchmarks"].values()),
            "ASSET_RESEARCH_MERGER_REPORT_MISMATCH")

    posting = accrual["merger_posting"]
    security = posting["security_id"]
    evidence = {
        "instrument_id": security, "source_run_id": run_id, "source_ledger_id": terminal["ledger_id"],
        "source_book_sha256": report["source_ledger_sha256"], "sqlite": db_ref,
        "report": {"path": str(source_root / ticker / "04_report.json"), "sha256": sha256(stored_report).hexdigest()},
        "replay_receipt": review_ref, "report_input_clock": metadata_ref,
    }
    rows = [{"event_upper_seq": row["event_upper_seq"], "ledger_id": row["ledger_id"], "kind": row["kind"],
             "business_date": row["as_of"][:10], "source_event_time": timestamp(row["as_of"]),
             "available_cash": row["cash"], "receivable_exact": row["cash_receivables_total"],
             "position_quantity": row["positions"].get(security, "0"), "unit_multiplier": 1,
             "cumulative_fees": row["fees_to_date"]} for row in book["events"]]
    merger = {"ticker": ticker, "legal_effective_date": posting["legal_effective_date"],
              "completion_evidence_available_by": timestamp(accrual["as_of"]),
              "retired_units": posting["retired_units"], "contract_usd_per_share": posting["gross_usd_per_share"],
              "receivable_usd": terminal["cash_receivables_total"], "isolated_cash_usd": terminal["cash"],
              "broker_cash_credit_in_model_usd": posting["cash_credit"], "broker_cash_available_at": posting["actual_payment_at"],
              "actual_project_intake_at": packet["evidence"][intake_field]}
    return {"case": key, "scope": SCOPE, "evidence": evidence, "report": report, "checkpoints": rows,
            "cash_merger": merger}


def prepare(key):
    if key in physical_terminal_preview.CASES:
        return physical_terminal_preview.prepare(key)
    if key == asset_unit_claim.CASE:
        return asset_unit_claim.prepare()
    if key == ETF_CLOSE_CASE:
        from .etf_close_preview import prepare as prepare_etf_close

        return prepare_etf_close()
    if key in MERGER_CASES:
        return merger_preview(key)
    is_october = key == OCTOBER_CASE
    is_spy_same_day = key == SPY_SAME_DAY_CASE
    catalog_path, catalog_sha, report_scope = CASE_CATALOGS.get(key, (CATALOG, CATALOG_SHA256, REPORT_SCOPE))
    raw = catalog_path.read_bytes()
    require(sha256(raw).hexdigest() == catalog_sha, "ASSET_RESEARCH_CATALOG_HASH_MISMATCH")
    catalog = json.loads(raw)
    require(catalog["purpose"] == SCOPE, "ASSET_RESEARCH_CATALOG_SCOPE_MISMATCH")
    entry = catalog["sources"].get(key)
    require(entry is not None, "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED")
    replay_receipt = read_sealed(catalog["replay_receipt"])
    source, terms = october_source(entry) if is_october else (native_source(key, entry), None)
    require(not source.get("unresolved_expiries"), "PHYSICAL_EXPIRY_UNRESOLVED")
    archived_report = json.loads(read_sealed(entry["report"]))
    if is_spy_same_day:
        ledger, archived_report = archived_report["input"], archived_report["report"]
    else:
        ledger = json.loads(read_sealed(entry["projection"]))
    report = build_report(ledger)
    valuation_times = [ledger["valuations"][i]["as_of"] for i in (0, -1)]
    require(ledger["scope"] == report_scope and report["scope"] == report_scope
            and ledger["source_ledger_sha256"] == document(source)[1]
            and report["source_ledger_id"] == entry["source_ledger_id"]
            and report["event_upper_seq"] == entry["event_upper_seq"]
            and valuation_times == entry["window"]
            and report == archived_report,
            "ASSET_RESEARCH_REPORT_BINDING_MISMATCH")
    if is_october:
        checkpoints = october_checkpoints(source, ledger, terms)
    elif is_spy_same_day:
        checkpoints, spy_same_day = spy_same_day_details(source, ledger, entry, json.loads(replay_receipt))
    else:
        checkpoints = asset_checkpoints(source, ledger["valuations"])
    require(checkpoints[-1]["available_cash"] == report["closing_nav"]
            and checkpoints[-1]["cumulative_fees"] == report["fees"],
            "ASSET_RESEARCH_TERMINAL_CASH_MISMATCH")
    binding = {**entry, "catalog_sha256": catalog_sha,
               "replay_receipt": catalog["replay_receipt"], "source_book_sha256": document(source)[1]}
    body = {"case": key, "scope": SCOPE, "evidence": binding,
            "report": report, "checkpoints": checkpoints}
    if is_spy_same_day:
        body["spy_same_day"] = spy_same_day
    if is_october:
        receipt = json.loads(replay_receipt)
        require(receipt["status"] == "PASS" and receipt["official_orders"] == 0
                and receipt["strict_asof_first_delivery_verified"] is False
                and all(report[key] == value for key, value in receipt["canonical_04"].items()),
                "ASSET_RESEARCH_REPORT_BINDING_MISMATCH")
        quote, settlement = terms["quote"], terms["cash_settlement_reference"]
        recorded = {row["kind"]: row for row in source["events"]}
        body["option_timing"] = {
            "quote_observed_at": quote["observed_at_utc"],
            "quote_historical_first_available_at": quote["source_first_available_at"],
            "exchange_expiry_business_date": terms["expiration"],
            "exchange_set_value": settlement["value"],
            "exchange_set_historical_published_at": settlement["historical_publication_at_utc"],
            "historical_project_intake_at": settlement["historical_project_ingested_at_utc"],
            "modeled_expiry_at": recorded["expiry"]["as_of"],
            "modeled_cash_value_at": recorded["cash_delivery"]["as_of"],
            "local_03_last_recorded_at": recorded["cash_delivery"]["recorded_at_utc"],
            "broker_cash_posted_at": recorded["cash_delivery"]["native_evidence"]["actual_cash_posting_at_utc"],
        }
    return body


class AssetResearchPreview(PortalHistory):
    def publish_preview(self, case):
        body = prepare(case)
        with self.transaction(write=True) as db:
            old = self.read_record(db, EVENT_RECORD, case, required=False)
            if old is not None:
                require(old["data"] == body, "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT")
                return old
            registered_at = self.now()
            require(instant(registered_at) >= instant(body["report"]["first_input_complete_at"]),
                    "ASSET_RESEARCH_INPUTS_NOT_AVAILABLE")
            return self.put(db, EVENT_RECORD, case, body["evidence"]["instrument_id"],
                            {"registered_at": registered_at, "available_at": self.now(),
                             "availability_clock": self.clock_basis, "data": body})

    def view(self, case, decision_at=None):
        at = timestamp(decision_at) if decision_at is not None else self.now()
        require(not case.startswith(MERGER_PREFIX) or case in MERGER_CASES, MISSING)
        require(not case.startswith(asset_unit_claim.PREFIX) or case == asset_unit_claim.CASE, MISSING)
        require(not case.startswith(physical_terminal_preview.PREFIX) or case in physical_terminal_preview.CASES, MISSING)
        require(self.path.is_file(), MISSING)
        with self.transaction() as db:
            record = self.read_record(db, EVENT_RECORD, case, required=False)
        require(record is not None, MISSING)
        data = record["data"]
        _, _, report_scope = CASE_CATALOGS.get(case, (CATALOG, CATALOG_SHA256, REPORT_SCOPE))
        if case in MERGER_CASES:
            report_scope = MERGER_REPORT_SCOPE
        if case == ETF_CLOSE_CASE:
            report_scope = ETF_CLOSE_REPORT_SCOPE
        if case == asset_unit_claim.CASE:
            report_scope = asset_unit_claim.REPORT_SCOPE
        if case in physical_terminal_preview.CASES:
            report_scope = physical_terminal_preview.REPORT_SCOPE
        require(data["case"] == case and data["scope"] == SCOPE
                and data["report"]["scope"] == report_scope
                and instant(data["report"]["first_input_complete_at"]) <= instant(record["registered_at"])
                <= instant(record["available_at"]), "ASSET_RESEARCH_PREVIEW_BINDING_INVALID")
        if instant(at) < instant(record["available_at"]):
            return {"status": "not_yet_available", "decision_at": at}
        if case in (CASE_CATALOGS.keys() | MERGER_CASES.keys() | physical_terminal_preview.CASES.keys()
                    | {ETF_CLOSE_CASE, asset_unit_claim.CASE}):
            require(data == prepare(case), "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT")
        return {"status": "available", "decision_at": at, **record}


def preview_path(state_dir):
    path = managed_database(state_dir, "asset_research_preview.sqlite3")
    require(not path.resolve().is_relative_to(PORTAL_STATE), "ISOLATED_PREVIEW_STATE_REQUIRED")
    return path


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--state-dir", required=True, type=Path)
    cli.add_argument("operation", choices=("publish-preview", "read"))
    cli.add_argument("--case", required=True)
    cli.add_argument("--decision-at")
    args = cli.parse_args()
    if args.operation != "read" and args.decision_at is not None:
        cli.error("--decision-at is for read only")
    try:
        store = AssetResearchPreview(preview_path(args.state_dir))
        result = (store.publish_preview(args.case) if args.operation == "publish-preview"
                  else store.view(args.case, args.decision_at))
    except (OSError, KeyError, TypeError, ValueError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
