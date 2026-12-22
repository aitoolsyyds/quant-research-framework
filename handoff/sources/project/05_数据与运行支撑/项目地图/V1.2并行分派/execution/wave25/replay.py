"""Read the frozen Wave21 seats and drive isolated 03 SQLite -> existing 04."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import csv
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import sys
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
SELECTION = LANES / "selection/wave21"
MIRROR = HERE / "candidate"
SOURCE_TREE = PROJECT if "--canonical" in sys.argv else MIRROR
sys.path[:0] = [str(SOURCE_TREE / "03_风控与交易执行/V1.2自有模拟"),
                str(SOURCE_TREE / "05_数据与运行支撑/项目地图/V1.2中控联调"),
                str(PROJECT / "03_风控与交易执行/V1.2自有模拟"),
                str(LANES / "portal"), str(LANES / "selection")]

from historical_03_to_04 import build_report, report_inputs, verify
from historical_portfolio import SCOPE, events_for, hash_body, load_book, persist, require
from performance import document


def ref(path):
    with path.open("rb") as handle:
        return {"path": str(path), "sha256": file_digest(handle, "sha256").hexdigest(), "bytes": path.stat().st_size}


def checked(reference):
    path = Path(reference["path"])
    seen = ref(path)
    require(all(seen[key] == reference[key] for key in ("sha256", "bytes") if key in reference),
            f"INPUT_CHANGED:{path.name}")
    return path


def load(path, sha256):
    return json.loads(checked({"path": str(path), "sha256": sha256}).read_bytes())


def save(path, value):
    content = json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    if path.exists():
        require(path.read_text() == content, f"REPORT_REOPEN_MISMATCH:{path.name}")
    else:
        path.write_text(content)


def parquet(path, columns, filters):
    return pq.read_table(path, columns=columns, filters=filters, use_threads=False, pre_buffer=False).to_pylist()


def is_action_seat(row):
    return (row["outcome"], row["frozen_label_status"], row["entry_model_status"]) == (
        "UNKNOWN_SLOT", "action_unresolved", "MODELED_ENTRY_PASSES")


def prepare():
    comparison = load(SELECTION / "comparison.json",
                      "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7")
    terms_path = HERE / "legal_terms.json"
    legal = load(terms_path, "b94b2bfadb122ad28819bc54d641146becd5f56f70faec937801f32d3d1c9fb2")
    require(legal["scope"] == SCOPE, "LEGAL_SCOPE_CHANGED")
    seats = checked({"path": str(SELECTION / "selected_window_seats.csv"),
                     "sha256": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"})
    with seats.open(newline="") as handle:
        mother = list(csv.DictReader(handle))
    unknowns = [row for row in mother if row["outcome"] == "UNKNOWN_SLOT"]
    action_seats = [row for row in unknowns if is_action_seat(row)]
    require((len(mother), len(unknowns), len(action_seats), len({r["security_id"] for r in action_seats}))
            == (7899, 68, 42, 41), "FROZEN_MOTHER_COUNT_CHANGED")
    freeze = checked(comparison["input_refs"]["contract"])
    contract = json.loads(freeze.read_bytes())
    require(contract["inputs"]["quotes"] == comparison["input_refs"]["quotes"]
            and contract["rights"] == comparison["input_refs"]["source_rights"], "RIGHTS_OR_QUOTE_BINDING_CHANGED")
    quotes, actions, rights, exceptions = (checked(spec) for spec in
        (contract["inputs"]["quotes"], contract["inputs"]["actions"], contract["rights"], contract["exceptions"]))
    frozen_sources = {path.name: ref(path) for path in (seats, freeze, quotes, actions, rights, exceptions, terms_path,
                                                        SELECTION / "comparison.json")}
    requirements = json.loads(exceptions.read_bytes())
    action_fields = ["permaticker", "date", "action", "ticker", "contraticker", "contra_permaticker",
                     "value", "official_unittype", "allowed_route", "known_additional_rights_exception"]
    action_rows = parquet(actions, action_fields,
                          [("permaticker", "in", sorted({int(r["security_id"].split(":")[1]) for r in action_seats})),
                           ("date", ">=", "2021-01-04"), ("date", "<=", "2021-04-01")])

    def actions_for(row):
        sid = int(row["security_id"].split(":")[1])
        return [item for item in action_rows if item["permaticker"] == sid
                and row["entry_at"][:10] <= item["date"] <= row["exit_at"][:10]]

    books, by_seat, used = {}, {}, {}
    for ticker, term in legal["terms"].items():
        month, security = term["seat"]
        seat, = [row for row in action_seats if [row["score_month"], row["security_id"]] == term["seat"]]
        require(ticker == seat["membership_ticker"] and seat["exchange_at_decision"] == "NASDAQ"
                and seat["entry_quote_ticker"] == ticker and seat["entry_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
                and seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
                and seat["last_trade_exit_date"] == term["vendor_date"], "SEAT_IDENTITY_CHANGED")
        public = checked({"path": str(HERE / "public" / f"{ticker}_nasdaq.html"), "sha256": term["nasdaq_sha256"]})
        source = public.read_text()
        legal_day = date.fromisoformat(term["legal_effective_date"])
        date_string = f"{legal_day:%B} {legal_day.day}, {legal_day.year}"
        require(all(marker in source for marker in (ticker, term["old_cusip"], term["usd_per_share"], date_string)),
                "EXCHANGE_TERMS_CHANGED")
        exchange_ref = {**ref(public), "url": "https://www.nasdaqtrader.com/TraderNews.aspx?id=" + term["nasdaq_id"]}
        used[public.name] = exchange_ref
        issuer_notice = None
        if "issuer_release_sha256" in term:
            issuer_notice = checked({"path": str(HERE / "public" / term["issuer_release_file"]),
                                     "sha256": term["issuer_release_sha256"]})
            used[issuer_notice.name] = {**ref(issuer_notice), "url": term["issuer_release"]}
        day = date.fromisoformat(term["public_confirmation_date_ny"])
        ny = ZoneInfo("America/New_York")
        if "issuer_posted_at" in term:
            posted_text = term["issuer_posted_at"]
            posted = datetime.fromisoformat(posted_text)
            republished = datetime.fromisoformat(term["historical_republished_minute_et"])
            require(issuer_notice and f'"datePublished": "{posted_text}"' in issuer_notice.read_text()
                    and posted < republished and republished.astimezone(ny).date() == day,
                    "ISSUER_INTRADAY_COMPLETION_UNPROVEN")
            upper = republished + timedelta(minutes=1)
        else:
            upper = datetime.combine(day + timedelta(days=1), time.min, ny)
        require(upper.astimezone(timezone.utc).isoformat() == term["completion_evidence_available_by"],
                "LEGAL_AVAILABILITY_BOUND_CHANGED")
        sid = int(security.split(":")[1])
        vendor = actions_for(seat)
        component, = [item for item in vendor if item["action"] == "acquisitioncash"]
        require({item["action"] for item in vendor} == {"delisted", "acquisitionby", "acquisitioncash"}
                and {item["ticker"] for item in vendor} == {ticker}
                and component["date"] == term["vendor_date"] and component["official_unittype"] == "USD/share"
                and Decimal(component["value"]) == Decimal(term["usd_per_share"])
                and not any(item["known_additional_rights_exception"] for item in vendor)
                and not any(item["security_id"] == security and
                            seat["entry_at"][:10] <= item["event_date"] <= seat["exit_at"][:10] for item in requirements),
                "VENDOR_RIGHTS_OR_OTHER_ACTION_UNRESOLVED")
        splits = parquet(actions, ["permaticker", "date", "action"],
                         [("permaticker", "==", sid), ("action", "==", "split"),
                          ("date", ">=", seat["entry_at"][:10])])
        read_dates = [date.fromisoformat(seat[key][:10]) for key in ("entry_at", "exit_at")]
        quote, = parquet(quotes, ["permaticker", "date", "ticker", "open", "volume", "field_issue_mask",
                                  "zero_volume", "close", "closeunadj"],
                         [("permaticker", "==", sid), ("date", "in", read_dates)])
        require(quote["date"] == read_dates[0] and quote["ticker"] == ticker and not quote["zero_volume"]
                and quote["volume"] > 0 and quote["field_issue_mask"] == 0 and quote["close"] > 0
                and quote["close"] == quote["closeunadj"] and not splits
                and Decimal(str(quote["open"])) == Decimal(seat["entry_open"]), "QUOTE_OR_SHARE_UNIT_UNRESOLVED")
        quote["date"] = quote["date"].isoformat()
        with localcontext() as context:
            context.prec = 48
            require(Decimal(seat["starting_slot_usd"]) == Decimal(1000) / int(seat["parent_denominator"]),
                    "FROZEN_SLOT_BUDGET_CHANGED")
        evidence = dict(term, security_id=security, ticker=ticker, exchange_notice=exchange_ref,
                        entry_quote=quote, entry_evidence_sha256=hash_body([contract["inputs"]["quotes"], quote]),
                        authoritative_source_sha256={key: value["sha256"] for key, value in frozen_sources.items()},
                        vendor_components=vendor, route="automatic_cash_only_ordinary_non_appraisal",
                        event_shares_per_normalized_unit="1", successor_security_id=None,
                        actual_project_intake_at=None, broker_cash_available_at=None)
        config = dict(scope=SCOPE, currency="USD", account_id=f"wave25-slot-{month}-{sid}",
                      model_basis="frozen_slot_cash_merger_receivable", starting_cash=seat["starting_slot_usd"],
                      matching="modeled_complete_fill_at_observed_open", price_basis="vendor_split_normalized",
                      fee_bps=10, max_positions=1, seat_sha256=hash_body(seat), evidence_sha256=hash_body(evidence))
        books[ticker] = dict(config=config, seat=seat, evidence=evidence)
        by_seat[f"{month}/{security}"] = ticker

    def resolution(row):
        key = f"{row['score_month']}/{row['security_id']}"
        if key in by_seat:
            return "ISOLATED_GROSS_RECEIVABLE_REPLAY", "Verified fixed cash entitlement on held ordinary shares."
        if key in legal["specific_held"]:
            return "UNKNOWN", legal["specific_held"][key]["reason"]
        if row["entry_model_status"] != "MODELED_ENTRY_PASSES":
            return "UNKNOWN", "Exact eligible opening and/or simulated entry remains unproved."
        if not is_action_seat(row):
            return "UNKNOWN", "Missing or nonqualifying original endpoint, outside this corporate-action handoff."
        codes = {item["action"] for item in actions_for(row)}
        if "spacmerger" in codes:
            reason = "Still needs old/new listing identifiers, election and class-specific point-in-time carry."
        elif codes & {"acquisitionstock", "spinoff"}:
            reason = "Still needs legal exchange terms, admitted successor open, and fractional or other distributions."
        elif "acquisitioncash" in codes:
            reason = "Vendor identifies a cash component. Full issuer terms, class, timing and completeness await review."
        else:
            reason = "Corporate-action gate unresolved; no complete legal entitlement proven for this seat."
        return "UNKNOWN", reason

    census = []
    for row in unknowns:
        key = f"{row['score_month']}/{row['security_id']}"
        outcome, reason = resolution(row)
        census.append(dict(key=key, ticker=row["membership_ticker"], opening=row["entry_at"], ending=row["exit_at"],
                           action_scope=is_action_seat(row), frozen_status=row["frozen_label_status"],
                           resolution=outcome, reason=reason,
                           sources=legal["specific_held"].get(key, {}).get("sources", []),
                           action_codes=sorted({item["action"] for item in actions_for(row)}) if is_action_seat(row) else []))
    for ticker, sha in (("APPHQ", "e1142e8b1a50e6a42abf8a89175f5599dec83b28760ea7541ce9fc53bc370e08"),
                        ("ACIA", "6f0defc4adcee96a19d50fa076b50f027d9c77a502efc41e341f0aab2c0ebe0d"),
                        ("PRVL", "b5418c9991e638b3a27012bddb5fbc96c409703a4d0e387d3cb0b57387c84edc")):
        public = checked({"path": str(HERE / "public" / f"{ticker}_nasdaq.html"), "sha256": sha})
        used[public.name] = ref(public)
    return books, census, frozen_sources | used, comparison["original_strategy_reports"]


def replay(output, packets, read_only):
    db = output / "ledger.sqlite3"
    books = {}
    for ticker, packet in packets.items():
        if read_only:
            book = load_book(db, hash_body(packet))
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(persist, db, packet) for _ in range(2)]
                book, repeated = [future.result() for future in futures]
            require(repeated == book == load_book(db, book["run_id"]), "PERSIST_REOPEN_MISMATCH")
        require(book["config"] == packet["config"] and book["run_id"] == hash_body(packet),
                "PERSISTED_MERGER_PACKET_BINDING_MISMATCH")
        require(verify(book) == 1, "CASH_MERGER_FILL_COUNT_MISMATCH")
        books[ticker] = book
    clock_file = output / "run_metadata.json"
    if not read_only and not clock_file.exists():
        save(clock_file, {"report_input_complete_at": datetime.now(timezone.utc).isoformat(),
                          "scope": "isolated_historical_research_no_publication"})
    public_at = json.loads(clock_file.read_bytes())["report_input_complete_at"]
    results = []
    for ticker, book in books.items():
        packet = packets[ticker]
        ledger = report_inputs(book, public_at)
        with localcontext() as context:
            context.prec = 48
            report = build_report(ledger)
        seat = packet["seat"]
        cash = Fraction(seat["residual_cash_after_buy"])
        due = Fraction(seat["modeled_quantity"]) * Fraction(packet["evidence"]["usd_per_share"])
        nav = cash + due
        end = book["events"][-1]
        require(Fraction(end["cash"]) == cash and Fraction(end["nav_exact"]) == nav
                and Fraction(end["cash_receivables_total"]) == due and not end["positions"]
                and report["source_ledger_sha256"] == document(book)[1]
                and report["source_ledger_id"] == end["ledger_id"]
                and report["closing_nav"] == format(Decimal(end["nav_exact"]), ".2f")
                and all(item["status"] == "missing" for item in report["benchmarks"].values()),
                "INDEPENDENT_ECONOMIC_RECONCILIATION_FAILED")
        case = output / ticker
        entries = {"03_packet": packet, "03_book": book, "04_input": ledger, "04_report": report}
        if read_only:
            for key, expected in entries.items():
                require(json.loads((case / f"{key}.json").read_bytes()) == expected, "FILE_REOPEN_MISMATCH")
        else:
            case.mkdir(exist_ok=True)
            for key, value in entries.items():
                save(case / f"{key}.json", value)
        results.append(dict(ticker=ticker, seat=f'{seat["score_month"]}/{seat["security_id"]}',
                            opening=seat["entry_at"], scheduled_horizon=seat["exit_at"],
                            original_slot_usd=seat["starting_slot_usd"], quantity=seat["modeled_quantity"],
                            open_price=seat["entry_open"], buy=seat["buy_notional"], fees=report["fees"],
                            legal_effective=packet["evidence"]["legal_effective_date"],
                            completion_evidence_available_by=packet["evidence"]["completion_evidence_available_by"],
                            usd_per_share=packet["evidence"]["usd_per_share"], cash=end["cash"],
                            receivable=end["cash_receivables_total"], nav_exact=end["nav_exact"],
                            report_return_pct=report["net_return_pct"], report_id=report["report_id"],
                            event_ids=[row["ledger_id"] for row in book["events"]], run_id=book["run_id"]))
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as connection:
        counts = [connection.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
                  for name in ("portfolio_runs", "portfolio_events")]
        require(counts == [len(packets), len(packets) * 4], "DUPLICATE_OR_MISSING_SQLITE_EVENT")
        require(connection.execute("PRAGMA quick_check").fetchone() == ("ok",), "SQLITE_INTEGRITY_FAILED")
    return results, counts, public_at


def negatives(output, package):
    bad = output / "rejected.sqlite3"
    statuses = []
    refusal = "CASH_MERGER_PACKET_NOT_REGISTERED"
    for name, field, key, value in (
        ("unbound price", "evidence", "usd_per_share", "9.51"),
        ("wrong security even with fresh hash", "evidence", "security_id", "SHARADAR:195389"),
        ("cash payment invented", "evidence", "broker_cash_available_at", package["seat"]["exit_at"]),
        ("corporate shares not 1:1", "evidence", "event_shares_per_normalized_unit", "0.5"),
        ("future public confirmation", "evidence", "completion_evidence_available_by", package["seat"]["exit_at"]),
        ("quantity changed", "seat", "modeled_quantity", "0.000001"),
    ):
        candidate = deepcopy(package)
        candidate[field][key] = value
        if name != "unbound price":
            candidate["config"][field + "_sha256"] = hash_body(candidate[field])
        try:
            persist(bad, candidate)
        except ValueError as error:
            require(str(error) == refusal, f"WRONG_REJECTION:{name}:{error}")
        else:
            raise AssertionError(f"MERGER_SHOULD_REFUSE:{name}")
        statuses.append(dict(control=name, refusal=refusal))
    require(not bad.exists(), "REJECTION_CREATED_SQLITE")
    return statuses


def ordinary_regression(refs):
    results = {}
    for name, details in refs.items():
        stored = json.loads(checked(details["source_book_ref"]).read_bytes())
        original_report = json.loads(checked(details["report_ref"]).read_bytes())
        path = Path(details["source_book_ref"]["path"]).with_name("ledger.sqlite3")
        source_ref = ref(path)
        book = load_book(path, stored["run_id"])
        original_packet = json.loads(path.with_name("03_packet.json").read_bytes())
        receipt_count = verify(book)
        require(book == stored and hash_body(original_packet) == book["run_id"]
                and events_for(original_packet) == book["events"] and receipt_count == details["fills"]
                and original_report["source_ledger_sha256"] == document(book)[1] and ref(path) == source_ref
                and original_report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing",
                f"CANONICAL_STOCK_READBACK_CHANGED:{name}")
        results[name] = dict(fills=receipt_count, closing_nav=original_report["closing_nav"],
                             same_pool="missing", sqlite_ref=source_ref, packet_ref=ref(path.with_name("03_packet.json")),
                             report_ref=details["report_ref"])
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=HERE / "accepted")
    parser.add_argument("--read-only", action="store_true")
    parser.add_argument("--canonical", action="store_true", help="Verify the canonical source read-only.")
    args = parser.parse_args()
    require(not args.canonical or args.read_only, "CANONICAL_SUPPORT_IS_READ_ONLY")
    output = args.output.resolve()
    require(HERE in output.parents, "OUTPUT_MUST_BE_INSIDE_THIS_WAVE")
    packets, census, sources, previous = prepare()
    if not args.read_only:
        output.mkdir(parents=True, exist_ok=True)
    cases, counts, observed = replay(output, packets, args.read_only)
    remaining = [row for row in census if row["resolution"] == "UNKNOWN"]
    stocks = ordinary_regression(previous)
    if not args.read_only:
        refusal = negatives(output, packets["EIGI"])
        save(output / "seat_dispositions.json", census)
        save(output / "verification.json", dict(cases=cases, source_refs=sources, ordinary_stock_regression=stocks,
             guarded_controls=refusal, run_count=counts[0], event_count=counts[1], original_unknown=68,
             remaining_research_unknown=len(remaining), remaining_entered_action_unknown=sum(
                 row["action_scope"] for row in remaining), formal_added=0, current_04_available_at=observed))
    else:
        original = json.loads((output / "verification.json").read_bytes())
        require(original["cases"] == cases and original["ordinary_stock_regression"] == stocks,
                "INDEPENDENT_PROCESS_REOPEN_MISMATCH")
    print(json.dumps(dict(read_only=args.read_only, cases=len(cases), sqlite_runs=counts[0], events=counts[1],
                          research_unknown=len(remaining), ordinary_stock_fills=sum(x["fills"] for x in stocks.values()),
                          formal_new_labels=0)))


if __name__ == "__main__":
    main()
