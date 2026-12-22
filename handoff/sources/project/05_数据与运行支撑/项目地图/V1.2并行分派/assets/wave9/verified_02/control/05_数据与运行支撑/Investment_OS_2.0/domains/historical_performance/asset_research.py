"""Consume sealed 04 asset projections in a separate local research preview."""
import argparse
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

from .admitted import PROJECT, managed_database
from history import PortalHistory
from performance import build_report, document, instant, money, require, timestamp


SCOPE = "isolated_research_preview_only"
REPORT_SCOPE = "isolated_asset_history_acceptance"
CATALOG = Path(__file__).with_name("asset_research_sources.json")
CATALOG_SHA256 = "54efce6da775f0d890b16c7116eb865ba154a47d45c1553466d3d4f09e8f1ff4"
EVENT_RECORD = "sealed_asset_research_preview"
MISSING = "ASSET_RESEARCH_PREVIEW_UNKNOWN"


def read_sealed(ref):
    path = PROJECT / ref["path"]
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "ASSET_RESEARCH_SOURCE_HASH_MISMATCH")
    return raw


def native_source(key, entry):
    ref = entry["sqlite"]
    db = PROJECT / ref["path"]
    require(not any(Path(f"{db}{suffix}").exists() for suffix in ("-wal", "-journal")),
            "ASSET_RESEARCH_SNAPSHOT_NOT_SEALED")
    read_sealed(ref)
    archived = json.loads(read_sealed(entry["book"]))
    research = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/research"
    if key == "spy-etf":
        sys.path.insert(0, str(research / "wave3"))
        from etf_ledger import snapshot
        source = snapshot(db)
        scope, instrument = source["config"]["scope"], source["config"]["instrument_id"]
    else:
        sys.path.insert(0, str(research / "wave4"))
        from option_replay import snapshot
        source = snapshot(db, "spx" if key == "spx-cash" else "spy")
        scope, instrument = source["scope"], source["terms"]["instrument_id"]
    read_sealed(ref)
    last = source["events"][-1]
    require(source == archived and scope == entry["source_scope"] and instrument == entry["instrument_id"]
            and last["ledger_id"] == entry["source_ledger_id"]
            and last["event_seq"] == entry["event_upper_seq"], "ASSET_RESEARCH_SOURCE_BINDING_MISMATCH")
    return source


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


def prepare(key):
    raw = CATALOG.read_bytes()
    require(sha256(raw).hexdigest() == CATALOG_SHA256, "ASSET_RESEARCH_CATALOG_HASH_MISMATCH")
    catalog = json.loads(raw)
    require(catalog["purpose"] == SCOPE, "ASSET_RESEARCH_CATALOG_SCOPE_MISMATCH")
    entry = catalog["sources"].get(key)
    require(entry is not None, "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED")
    read_sealed(catalog["replay_receipt"])
    source = native_source(key, entry)
    require(not source.get("unresolved_expiries"), "PHYSICAL_EXPIRY_UNRESOLVED")
    ledger = json.loads(read_sealed(entry["projection"]))
    report = build_report(ledger)
    valuation_times = [ledger["valuations"][i]["as_of"] for i in (0, -1)]
    require(ledger["scope"] == REPORT_SCOPE and report["scope"] == REPORT_SCOPE
            and ledger["source_ledger_sha256"] == document(source)[1]
            and report["source_ledger_id"] == entry["source_ledger_id"]
            and report["event_upper_seq"] == entry["event_upper_seq"]
            and valuation_times == entry["window"]
            and report == json.loads(read_sealed(entry["report"])),
            "ASSET_RESEARCH_REPORT_BINDING_MISMATCH")
    checkpoints = asset_checkpoints(source, ledger["valuations"])
    require(checkpoints[-1]["available_cash"] == report["closing_nav"]
            and checkpoints[-1]["cumulative_fees"] == report["fees"],
            "ASSET_RESEARCH_TERMINAL_CASH_MISMATCH")
    binding = {**entry, "catalog_sha256": CATALOG_SHA256,
               "replay_receipt": catalog["replay_receipt"], "source_book_sha256": document(source)[1]}
    return {"case": key, "scope": SCOPE, "evidence": binding,
            "report": report, "checkpoints": checkpoints}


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
        require(self.path.is_file(), MISSING)
        with self.transaction() as db:
            record = self.read_record(db, EVENT_RECORD, case, required=False)
        require(record is not None, MISSING)
        data = record["data"]
        require(data["case"] == case and data["scope"] == SCOPE
                and data["report"]["scope"] == REPORT_SCOPE
                and instant(data["report"]["first_input_complete_at"]) <= instant(record["registered_at"])
                <= instant(record["available_at"]), "ASSET_RESEARCH_PREVIEW_BINDING_INVALID")
        if instant(at) < instant(record["available_at"]):
            return {"status": "not_yet_available", "decision_at": at}
        return {"status": "available", "decision_at": at, **record}


def preview_path(state_dir):
    path = managed_database(state_dir, "asset_research_preview.sqlite3")
    require(not path.is_relative_to(CATALOG.parents[2] / "local"), "ISOLATED_PREVIEW_STATE_REQUIRED")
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
