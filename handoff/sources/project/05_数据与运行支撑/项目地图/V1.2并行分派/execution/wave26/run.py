"""Seal the second set of Q1 cash-right candidates and replay through original 03/04."""
import argparse
import csv
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1]
PRIOR = HERE.parent / "wave25"
MIRROR = HERE / "mirror"
CORE = ROOT / "03_风控与交易执行/V1.2自有模拟"
ADAPTER = ROOT / "05_数据与运行支撑/项目地图/V1.2中控联调"
SOURCE = LANES / "selection/wave21"
CLI = MIRROR / "historical_merger_cli.py"
OUT = HERE / "accepted"
NY = ZoneInfo("America/New_York")
SEC = "https://www.sec.gov/Archives/edgar/data/"
sys.path[:0] = [str(MIRROR), str(ADAPTER), str(LANES / "portal"), str(LANES / "selection")]
from historical_portfolio import SCOPE, events_for, hash_body, require
from historical_merger_receivable import merger_events
from historical_merger_registry import registered_packet
from historical_03_to_04 import build_report, report_inputs, verify
from performance import document


def ref(path):
    with path.open("rb") as handle:
        return dict(path=str(path), sha256=file_digest(handle, "sha256").hexdigest(), bytes=path.stat().st_size)


def check(path, sha256):
    item = ref(path)
    require(item["sha256"] == sha256, "SOURCE_SHA_MISMATCH:" + path.name)
    return item


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    content = json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    if path.exists():
        require(path.read_text() == content, "EXISTING_COPY_DIFFERS:" + path.name)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


def prepare():
    seats = SOURCE / "selected_window_seats.csv"
    review = HERE / "legal_review.json"
    prior_result = PRIOR / "RESULT.json"
    comparison = SOURCE / "comparison.json"
    refs = [check(seats, "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
            check(comparison, "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
            check(prior_result, "ef540500a40b41a1762842a73e48873114fbb4ece202abd0e12d6601063be0e0"),
            check(review, "986596df3fd3c4f2d6cebc1b205435235c2ae5452f77953b533d0d511fad186c")]
    prior = read(prior_result)
    previous = prior["outputs"]["accepted/seat_dispositions.json"]
    refs.append(check(Path(previous["path"]), previous["sha256"]))
    before = {r["key"]:r for r in read(Path(previous["path"]))}
    require(len(before) == 68 and sum(r["action_scope"] and r["resolution"] == "UNKNOWN" for r in before.values()) == 36,
            "WAVE25_CENSUS_CHANGED")
    contract_ref = read(comparison)["input_refs"]["contract"]
    refs.append(check(Path(contract_ref["path"]), contract_ref["sha256"]))
    contract = read(Path(contract_ref["path"]))
    paths = {}
    for key, source in (("quotes", contract["inputs"]["quotes"]), ("actions", contract["inputs"]["actions"]),
                        ("rights", contract["rights"]), ("exceptions", contract["exceptions"])):
        paths[key] = Path(source["path"])
        refs.append(check(paths[key], source["sha256"]))
    exceptions = read(paths["exceptions"])
    frozen = {Path(r["path"]).name:r["sha256"] for r in refs}
    with seats.open(newline="") as handle:
        originals = {f'{r["score_month"]}/{r["security_id"]}':r for r in csv.DictReader(handle)
                     if r["outcome"] == "UNKNOWN_SLOT"}

    def parquet(kind, fields, filters):
        return pq.read_table(paths[kind], columns=fields, filters=filters, use_threads=False, pre_buffer=False).to_pylist()

    settings = read(review)
    packets, fresh, public_refs = {}, {}, {}
    sec_proof = {}
    for ticker, term in settings["terms"].items():
        sid = term["sid"]
        security = f"SHARADAR:{sid}"
        key = f'{term["month"]}/{security}'
        require(before[key]["action_scope"] and before[key]["resolution"] == "UNKNOWN"
                and before[key]["ticker"] == ticker, "SEAT_ALREADY_REGISTERED_OR_CHANGED")
        seat = originals[key]
        start, stop = [date.fromisoformat(seat[k][:10]) for k in ("entry_at", "exit_at")]
        require(seat["entry_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
                and seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
                and seat["entry_quote_ticker"] == ticker == seat["membership_ticker"]
                and seat["exchange_at_decision"] == "NASDAQ" and seat["last_trade_exit_date"] == term["vendor"],
                "FROZEN_SEAT_IDENTITY_CHANGED:" + ticker)
        with localcontext() as context:
            context.prec = 48
            require(Decimal(seat["starting_slot_usd"]) == Decimal(1000) / int(seat["parent_denominator"]),
                    "FROZEN_SLOT_ALLOCATION_CHANGED")
        issuer = SEC + term["edgar"]
        extra = [term[name] for name in ("secondary", "identity", "clock_source", "clock_support") if name in term]
        sources = [issuer, *extra]
        archives = {}
        if "alert" in term:
            source = f'https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-{term["alert"]}'
            file = HERE / "public" / f"{ticker}_nasdaq.html"
            literal = file.read_text()
            require(all(x in literal for x in [term["cusip"], term["cash"], term.get("historical_ticker", ticker)]),
                    "EXCHANGE_NOTICE_TERMS_MISMATCH:" + ticker)
            archives[file.name] = {**ref(file), "url": source}
            sources.append(source)
        else:
            require("identity" in term, "PUBLIC_IDENTITY_UNPROVEN:" + ticker)
        if "clock_archive" in term:
            file = HERE / "public" / term["clock_archive"]
            require(term["clock_marker"] in file.read_text(), "PUBLIC_CLOCK_ARCHIVE_MISMATCH")
            archives[file.name] = {**ref(file), "url": term.get("clock_source", term.get("secondary"))}
        public_refs.update(archives)
        day = date.fromisoformat(term["day"])
        minute = term.get("minute")
        if minute:
            reported = datetime.fromisoformat(minute)
            require(reported.astimezone(NY).date() == day and reported.astimezone(NY).utcoffset() == reported.utcoffset()
                    and "clock_source" in term, "INTRADAY_DISCLOSURE_CLOCK_NOT_BOUND")
            if "clock_marker" in term:
                source_time = datetime.fromisoformat(term["clock_marker"])
                require(reported <= source_time < reported + timedelta(minutes=1), "PUBLISHED_MINUTE_MISMATCH")
            visible = reported + timedelta(minutes=1)
        else:
            visible = datetime.combine(day + timedelta(days=1), time.min, NY)
        visible = visible.astimezone(timezone.utc)
        require(start < date.fromisoformat(term["legal"]) <= visible.astimezone(NY).date()
                and datetime.fromisoformat(seat["entry_at"]) < visible < datetime.fromisoformat(seat["exit_at"]),
                "LEGAL_OR_PUBLIC_AVAILABILITY_OUTSIDE_HORIZON:" + ticker)

        identity_fields = ["permaticker", "ticker", "date", "action", "contraticker", "contra_permaticker",
                           "value", "official_unittype", "known_additional_rights_exception", "allowed_route"]
        ids = [("permaticker", "==", sid)]
        actions = parquet("actions", identity_fields, [*ids, ("date", ">=", str(start)), ("date", "<=", str(stop))])
        calendar_codes = {"acquisitioncash", "acquisitionby", "delisted"}
        if ticker != term.get("historical_ticker", ticker):
            calendar_codes |= {"tickerchangefrom", "tickerchangeto"}
            alias, = [a for a in actions if a["action"] == "tickerchangefrom"]
            require(alias["contraticker"] == term["historical_ticker"] and alias["date"] == term["vendor"],
                    "HISTORICAL_TICKER_ALIAS_CHANGED")
        component, = [a for a in actions if a["action"] == "acquisitioncash"]
        require({a["action"] for a in actions} == calendar_codes and {a["ticker"] for a in actions} == {ticker}
                and component["date"] == term["vendor"] and component["official_unittype"] == "USD/share"
                and component["allowed_route"] == "CONVERT_TARGET_BASIS;CHECK_OTHER_RIGHTS_CVR_EVENT_DATE"
                and Decimal(term["cash"]) == Decimal(component["value"])
                and not any(a["known_additional_rights_exception"] for a in actions)
                and not any(e["security_id"] == security and str(start) <= e["event_date"] <= str(stop)
                            for e in exceptions), "ADDITIONAL_RIGHTS_OR_VENDOR_TERMS_UNRESOLVED:" + ticker)
        require(not parquet("actions", ["action"], [*ids, ("action", "==", "split"), ("date", ">=", str(start))]),
                "POST_ENTRY_SPLIT_REQUIRES_UNIT_REVIEW:" + ticker)
        quote, = parquet("quotes", ["permaticker", "date", "ticker", "open", "volume", "zero_volume",
                                    "field_issue_mask", "close", "closeunadj"], [*ids, ("date", "in", [start, stop])])
        require(quote["date"] == start and quote["ticker"] == ticker and not quote["zero_volume"]
                and quote["volume"] > 0 and quote["field_issue_mask"] == 0
                and quote["close"] == quote["closeunadj"] and quote["close"] > 0
                and Decimal(str(quote["open"])) == Decimal(seat["entry_open"]), "OPENING_PRICE_OR_UNITS:" + ticker)
        quote["date"] = str(start)
        terms = dict(term, sources=sources, public_archives=archives)
        proof = dict(terms=terms, seat=[term["month"], security], security_id=security, ticker=ticker,
                     old_cusip=term["cusip"], legal_effective_date=term["legal"],
                     completion_evidence_available_by=visible.isoformat(), usd_per_share=term["cash"],
                     entry_quote=quote, entry_evidence_sha256=hash_body([contract["inputs"]["quotes"]["sha256"], quote]),
                     source_sha256=frozen, vendor_action_rows=actions,
                     route="automatic_cash_only_ordinary_non_appraisal", successor_security_id=None,
                     event_shares_per_normalized_unit="1", broker_cash_available_at=None, actual_historical_intake_at=None)
        config = dict(scope=SCOPE, currency="USD", account_id=f"wave26-slot-{term['month']}-{sid}",
                      model_basis="frozen_slot_cash_merger_receivable", starting_cash=seat["starting_slot_usd"],
                      matching="modeled_complete_fill_at_observed_open", price_basis="vendor_split_normalized",
                      fee_bps=10, max_positions=1, seat_sha256=hash_body(seat), evidence_sha256=hash_body(proof))
        packets[ticker] = dict(config=config, seat=seat, evidence=proof)
        fresh[key] = proof
        sec_proof[ticker] = sources

    rows = []
    for key, prior_row in before.items():
        row = dict(prior_row)
        row["previous_resolution"] = prior_row["resolution"]
        if key in fresh:
            proof = fresh[key]
            row.update(resolution="WAVE26_GROSS_RECEIVABLE_CALCULATED",
                       reason="Ordinary cash right established before original horizon. Cash availability unknown.",
                       sources=proof["terms"]["sources"])
        elif key in settings["held"]:
            _, row["reason"], source = settings["held"][key]
            row["sources"] = list(dict.fromkeys([source, *row["sources"]]))
        rows.append(row)
    return packets, rows, refs + list(public_refs.values()), sec_proof


def registry_for(packets):
    delta = {}
    for packet in packets.values():
        config, proof = packet["config"], packet["evidence"]
        events = merger_events(packet)
        delta[hash_body(packet)] = dict(seat=proof["seat"], gross_usd_per_share=proof["usd_per_share"],
                                       seat_sha256=config["seat_sha256"], evidence_sha256=config["evidence_sha256"],
                                       config_sha256=hash_body(config), terminal_ledger_id=events[-1]["ledger_id"])
    return delta


def proposal(packets, rows):
    save(HERE / "registry_increment.json", registry_for(packets))
    save(OUT / "seat_dispositions.json", rows)
    for ticker, packet in packets.items():
        save(OUT / ticker / "03_packet.json", packet)


def execution(packets, rows, refs, sec_proof, read_only):
    check(HERE / "registry_before.json", "825070118977664c63a316776635f8ebb5addb0b117c9f2dd6a12f2215ccf655")
    before = read(HERE / "registry_before.json")
    addition = read(HERE / "registry_increment.json")
    require(addition == registry_for(packets) and not before.keys() & addition.keys()
            and read(MIRROR / "historical_merger_registry.json") == before | addition
            and all(v["seat"] not in [w["seat"] for w in before.values()] for v in addition.values()),
            "REGISTRY_INCREMENT_DIFFERS_FROM_SOURCE_BOUND_PROPOSAL")
    db = OUT / "ledger.sqlite3"
    native = []

    def call(name, path, mode, target, expect=0, refuse=None):
        argv = [sys.executable, "-B", str(CLI), mode, "--packet", str(path), "--db", str(target)]
        result = subprocess.run(argv, cwd=HERE, timeout=15, capture_output=True, text=True)
        require(result.returncode == expect and (refuse is None or result.stderr.strip() == refuse),
                f"CLI:{name}:{result.returncode}:{result.stderr}")
        native.append(dict(name=name, argv=argv, exit_code=result.returncode, stderr=result.stderr.strip(),
                           packet_ref=ref(path)))
        return json.loads(result.stdout) if expect == 0 else None

    books = {}
    for ticker, packet in packets.items():
        path = OUT / ticker / "03_packet.json"
        require(read(path) == packet, "PACKET_CHANGED_AFTER_PROPOSAL:" + ticker)
        expected = registered_packet(packet)
        if not read_only:
            opened = call(ticker + "_write", path, "replay", db)
            starting = ref(db)
            book = call(ticker + "_repeat", path, "replay", db)
            require(book == opened and ref(db) == starting, "DUPLICATE_DB_DIFFERS:" + ticker)
        readback = call(ticker + "_reopen", path, "read", db)
        if not read_only:
            require(readback == opened, "REOPEN_DIFFERS:" + ticker)
        require(readback["config"] == packet["config"] and readback["run_id"] == hash_body(packet)
                and readback["events"][-1]["ledger_id"] == expected["terminal_ledger_id"]
                and readback["events"] == events_for(packet) and verify(readback) == 1, "ACCOUNT_EVENT_MISMATCH")
        books[ticker] = readback

    original_stocks = {}
    comparison = read(SOURCE / "comparison.json")
    for name, record in comparison["original_strategy_reports"].items():
        path = Path(record["source_book_ref"]["path"])
        check(path, record["source_book_ref"]["sha256"])
        old = read(path)
        packet_path = path.with_name("03_packet.json")
        require(events_for(read(packet_path)) == old["events"] and verify(old) == record["fills"],
                "ORDINARY_STOCK_REGRESSION_CHANGED")
        original_stocks[name] = dict(fills=record["fills"], packet=ref(packet_path), book=ref(path))

    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as cursor:
        count_runs = cursor.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone()[0]
        count_events = cursor.execute("SELECT COUNT(*) FROM portfolio_events").fetchone()[0]
        require((count_runs, count_events) == (len(packets), 4 * len(packets)), "DB_CARDINALITY_WRONG")
        require(cursor.execute("PRAGMA quick_check").fetchone() == ("ok",), "SQLITE_INTEGRITY_FAILED")
    stable = ref(db)
    prior_cases = read(PRIOR / "accepted/verification.json")["cases"]
    prior_db = PRIOR / "accepted/ledger.sqlite3"
    previous = ref(prior_db)
    for case in prior_cases:
        ticker = case["ticker"]
        folder = PRIOR / "accepted" / ticker
        book = call("prior_" + ticker, folder / "03_packet.json", "read", prior_db)
        require(book == read(folder / "03_book.json") and verify(book) == 1, "PRIOR_CASE_REGRESSION")
    require(ref(prior_db) == previous, "PRIOR_LEDGER_CHANGED")

    metadata = OUT / "run_metadata.json"
    if not read_only and not metadata.exists():
        save(metadata, {"report_input_complete_at": datetime.now(timezone.utc).isoformat(),
                        "scope": "historical_research_only"})
    available = read(metadata)["report_input_complete_at"]
    cases = []
    for ticker, book in books.items():
        packet = packets[ticker]
        seat, proof = packet["seat"], packet["evidence"]
        terminal = book["events"][-1]
        due = Fraction(seat["modeled_quantity"]) * Fraction(proof["usd_per_share"])
        balance = Fraction(seat["residual_cash_after_buy"])
        ledger = report_inputs(book, available)
        with localcontext() as context:
            context.prec = 48
            report = build_report(ledger)
        require(Fraction(terminal["cash_receivables_total"]) == due and Fraction(terminal["cash"]) == balance
                and Fraction(terminal["nav_exact"]) == due + balance and not terminal["positions"]
                and all(row["merger_posting"]["cash_credit"] == "0" for row in book["events"]
                        if "merger_posting" in row)
                and report["source_ledger_sha256"] == document(book)[1]
                and report["source_ledger_id"] == terminal["ledger_id"]
                and report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing",
                "INDEPENDENT_04_ECONOMIC_RECONCILIATION_FAILED:" + ticker)
        for filename, obj in (("03_book", book), ("04_input", ledger), ("04_report", report)):
            path = OUT / ticker / (filename + ".json")
            if read_only:
                require(read(path) == obj, "REPORT_CHANGED_ON_RESTART:" + ticker)
            else:
                save(path, obj)
        cases.append(dict(ticker=ticker, seat=proof["seat"], price=seat["entry_open"], buy_quantity=seat["modeled_quantity"],
                          legal_effective=proof["legal_effective_date"], public_available_by=proof["completion_evidence_available_by"],
                          horizon=seat["exit_at"], usd_per_share=proof["usd_per_share"],
                          receivable=terminal["cash_receivables_total"], cash=terminal["cash"],
                          nav_exact=terminal["nav_exact"], simulated_fees=report["fees"], report_id=report["report_id"],
                          return_pct=report["net_return_pct"], sources=sec_proof[ticker], run_id=book["run_id"]))
    if not read_only:
        sample = packets["PAND"]
        for name, change in (
            ("cash_rehashed", {"usd_per_share":"60.01"}),
            ("upstream_ref_rehashed", {"entry_evidence_sha256":"1" * 64}),
            ("after_horizon_rehashed", {"completion_evidence_available_by":sample["seat"]["exit_at"]}),
            ("incorrect_common_identity_rehashed", {"old_cusip":"698340114"}),
            ("paid_rehashed", {"broker_cash_available_at":sample["seat"]["exit_at"]}),
        ):
            candidate = deepcopy(sample)
            candidate["evidence"].update(change)
            candidate["config"]["evidence_sha256"] = hash_body(candidate["evidence"])
            path = OUT / "rejected" / (name + ".json")
            save(path, candidate)
            denied = OUT / "would_create.sqlite3"
            call(name, path, "replay", denied, 2, "CASH_MERGER_PACKET_NOT_REGISTERED")
            call(name + "_read", path, "read", db, 2, "CASH_MERGER_PACKET_NOT_REGISTERED")
            require(not denied.exists() and ref(db) == stable, "INVALID_GATE_MUTATED_DB")
    remaining = [row for row in rows if row["resolution"] == "UNKNOWN"]
    response = dict(cases=cases, prior_cases_preserved=len(prior_cases), sqlite_event_count=count_events,
                    research_unknown_before=62, research_unknown_after=len(remaining), action_unknown_before=36,
                    action_unknown_after=sum(row["action_scope"] for row in remaining), formal_unknown=68,
                    formal_added=0, provider_actual_cash_credits=0, simulated_sale_fills=0,
                    ordinary_stock_regression=original_stocks, source_refs=refs, local_04_available_at=available)
    if read_only:
        require(read(OUT / "verification.json") == response, "INDEPENDENT_PROCESS_OUTPUT_CHANGED")
    else:
        save(OUT / "verification.json", response)
        save(OUT / "native_commands.json", native)
    print(json.dumps(dict(mode="read" if read_only else "replay", accepted=len(cases), arguments=len(native),
                          sqlite_events=count_events, action_unknown=response["action_unknown_after"],
                          research_unknown=len(remaining), prior_preserved=len(prior_cases)), ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("propose", "replay", "read"))
    args = parser.parse_args()
    packets, rows, refs, sec_proof = prepare()
    if args.mode == "propose":
        proposal(packets, rows)
        print(json.dumps(dict(proposed_cases=len(packets), dynamically_admitted=0)))
    else:
        execution(packets, rows, refs, sec_proof, args.mode == "read")


if __name__ == "__main__":
    main()

