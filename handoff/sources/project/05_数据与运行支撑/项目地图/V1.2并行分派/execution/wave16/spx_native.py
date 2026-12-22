"""03-native-style isolated admission and ledger for the single accepted SPX research contract."""
import argparse
from contextlib import closing
from datetime import datetime, time, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
RESEARCH = LANES / "research/wave4"
ACCEPTED = RESEARCH / "moderator_recheck"
POLICY = HERE / "policy.json"
POLICY_FILE_SHA = "efda3e52ec31ea4a072774fc9cf6e57f19c11c4838a6c71c2fa2d351ce58578a"
EVIDENCE_SHA = "02b869d13dbcdfdbd40f4c4d82db22aa3d3407c53e8ab85c9d32f9a3096f7e3f"
ACCEPTANCE_SHA = "ef7c2e1ce166295f399d952b69017229b540034a0fe1dc2690cb29bdb2539ce7"
INSTRUMENT = "OSI:SPX   230915C04490000"
TARGET_SCHEMA = "V1.2.02.historical_option_fixture.v1"
BOOK_SCHEMA = "V1.2.03.historical_option_sqlite.v1"
STEPS = ("initial_cash", "open", "mark", "expiry", "cash_delivery")
UNKNOWN = {"broker_order_id": None, "broker_fill_id": None, "actual_account_position": None,
           "actual_exercise": None, "actual_assignment": None, "actual_cash_posting_at_utc": None,
           "actual_fund_or_share_delivery": None}
sys.path[:0] = [str(PROJECT / "03_风控与交易执行/V1.2自有模拟"), str(RESEARCH), str(LANES / "portal")]
from historical_portfolio import SCOPE
from paper_ledger import encoded, hash_body, instant, require
from option_replay import transition
from performance import BASIS, SCHEMA, build_report, document

DDL = (
    """CREATE TABLE IF NOT EXISTS option_runs(
       run_id TEXT PRIMARY KEY, account_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL, digest TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS option_events(
       run_id TEXT NOT NULL REFERENCES option_runs(run_id), seq INTEGER NOT NULL, kind TEXT NOT NULL,
       request TEXT NOT NULL, body TEXT NOT NULL, ledger_id TEXT NOT NULL UNIQUE,
       PRIMARY KEY(run_id,seq), UNIQUE(run_id,kind))""",
)


def pairs(items):
    mapping = dict(items)
    require(len(mapping) == len(items), "DUPLICATE_JSON_FIELD")
    return mapping


def read_json(path):
    return json.loads(path.read_bytes(), object_pairs_hook=pairs)


def clock():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def scoped(path):
    resolved = path.resolve()
    require(resolved != HERE and resolved.is_relative_to(HERE) and not path.is_symlink(), "OUTPUT_MUST_BE_IN_WAVE16")
    for candidate in (resolved, *(resolved.with_name(resolved.name + suffix) for suffix in ("-journal", "-wal", "-shm"))):
        require(not candidate.is_symlink() and (not candidate.exists() or candidate.stat().st_nlink == 1),
                "OUTPUT_MUST_HAVE_SINGLE_LOCAL_OWNER")
    return resolved


def accepted_terms():
    evidence, receipt = ACCEPTED / "evidence.json", ACCEPTED / "verification.json"
    require(digest(evidence) == EVIDENCE_SHA and digest(receipt) == ACCEPTANCE_SHA, "ACCEPTED_RESEARCH_SOURCE_CHANGED")
    verified = read_json(receipt)
    require(verified["status"] == "PASS_BOUNDED_OPTION_REPLAY" and verified["input_packet_sha256"] == EVIDENCE_SHA,
            "RESEARCH_VERIFICATION_BINDING_INVALID")
    terms = read_json(evidence)["cases"]["spx"]
    series = re.fullmatch(r"([A-Z ]{6})([0-9]{6})([CP])([0-9]{8})", terms["osi"])
    require(terms["instrument_id"] == INSTRUMENT == "OSI:" + terms["osi"] and series is not None,
            "SPX_OSI_IDENTITY_MISMATCH")
    root, expiry, right, strike = series.groups()
    quote, reference = terms["quote"], terms["cash_settlement_reference"]
    require(root.rstrip() == terms["root"] == "SPX" and right == "C" and terms["right"] == "call"
            and datetime.strptime(expiry, "%y%m%d").date().isoformat() == terms["expiration"] == reference["business_date"]
            and Decimal(strike) / 1000 == Decimal(terms["strike"])
            and terms["style"] == "European" and terms["settlement_type"] == "cash_standard_am_set"
            and terms["premium_multiplier_usd"] == 100 and reference["symbol"] == "SET"
            and reference["price_type"] == "official_special_opening_quotation"
            and quote["source_first_available_at"] is None and reference["historical_publication_at_utc"] is None
            and 0 < Decimal(quote["bid"]) <= Decimal(quote["ask"]) and quote["ask_size_contracts"] >= 1,
            "SPX_REVIEWED_CONTRACT_OR_SOURCE_TERMS_MISMATCH")
    return terms


def validate_policy(policy):
    require(policy.get("allow_historical_research_model") is True
            and policy.get("allow_broker_or_exchange_order") is False
            and policy.get("allow_use_of_real_account") is False, "RESEARCH_PERMISSION_REQUIRED")
    require(digest(POLICY) == POLICY_FILE_SHA and policy == read_json(POLICY)
            and policy["scope"] == SCOPE and policy["currency"] == "USD"
            and policy["instrument_id"] == INSTRUMENT and policy["evidence_packet_sha256"] == EVIDENCE_SHA
            and policy["accepted_evidence_receipt_sha256"] == ACCEPTANCE_SHA
            and policy["max_contracts"] == 1 and policy["assumed_fees_cents"] == 0,
            "RESEARCH_POLICY_NOT_IN_LOCAL_ALLOWLIST")
    return policy


def market_cuts(policy, terms):
    tz = ZoneInfo(policy["settlement_checkpoint_timezone"])
    cutoff = time.fromisoformat(policy["settlement_checkpoint_local_time"])

    def boundary(day):
        stamp = datetime.combine(datetime.fromisoformat(day).date(), cutoff, tz)
        return stamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    quoted = terms["quote"]["observed_at_utc"]
    return {"open": quoted, "mark": quoted, "expiry": boundary(terms["expiration"]),
            "cash_delivery": boundary(terms["cash_settlement_reference"]["cash_value_date"])}


def configuration(envelope, policy, terms):
    target = envelope["target"]
    require(envelope["status"] == "TARGET" and set(envelope) == {"target", "target_id", "status"}
            and envelope["target_id"] == hash_body(target), "HISTORICAL_TARGET_HASH_MISMATCH")
    require(target["instrument_id"] == policy["instrument_id"] == terms["instrument_id"]
            and target["asset_class"] == policy["asset_class"], "OPTION_INSTRUMENT_NOT_ELIGIBLE")
    require(type(target["quantity"]) is int and 1 <= target["quantity"] <= policy["max_contracts"]
            and target["side"] == "buy_to_open", "OPTION_QUANTITY_OR_SIDE_NOT_ELIGIBLE")
    require(target.get("mode") == "local_historical_replay" and target.get("scope") == SCOPE,
            "RESEARCH_PERMISSION_REQUIRED")
    fixed = {"schema_version": TARGET_SCHEMA, "publisher": "wave16_local_research_fixture",
             "asset_class": policy["asset_class"], "scope": SCOPE, "mode": "local_historical_replay",
             "strategy_id": policy["strategy_id"], "instrument_id": INSTRUMENT, "currency": "USD",
             "quantity": 1, "side": "buy_to_open", "quote_sha256": hash_body(terms["quote"]),
             "policy_sha256": hash_body(policy)}
    require({key: value for key, value in target.items() if key not in {
        "decision_at", "earliest_execution_at", "expires_at"}} == fixed, "OPTION_TARGET_OR_QUOTE_BINDING_INVALID")
    require(instant(target["decision_at"]) < instant(target["earliest_execution_at"])
            == instant(terms["quote"]["observed_at_utc"]) < instant(target["expires_at"]),
            "OPTION_TARGET_CLOCK_MISMATCH")
    cost = Decimal(terms["quote"]["ask"]) * terms["premium_multiplier_usd"] * 100
    require(cost <= policy["max_entry_debit_cents"] and cost <= policy["starting_cash_cents"],
            "OPTION_RESEARCH_CASH_LIMIT_EXCEEDED")
    key = hash_body([BOOK_SCHEMA, policy["account_id"], policy["instrument_id"]])
    return {"run_id": key, "scope": SCOPE, "account_id": policy["account_id"], "policy": policy,
            "target": envelope, "evidence_sha256": EVIDENCE_SHA, "reference_cuts_utc": market_cuts(policy, terms)}


def event_for(config, terms, previous, request, at):
    name = request["kind"]
    policy = config["policy"]
    old = {key: previous[key] if previous else 0 for key in (
        "contracts_open", "available_cash_cents", "settlement_receivable_cents", "option_mark_cents"
    )}
    if name == "initial_cash":
        require(previous is None and request == {"kind": name, "target_id": config["target"]["target_id"]},
                "INVALID_INITIAL_FUNDING")
        simulated = config["target"]["target"]["decision_at"]
        balances = {**old, "available_cash_cents": policy["starting_cash_cents"]}
    else:
        require(previous is not None and previous["kind"] == STEPS[STEPS.index(name) - 1],
                "OPTION_LIFECYCLE_OUT_OF_ORDER")
        require(request["instrument_id"] == INSTRUMENT and request["target_id"] == config["target"]["target_id"],
                "OPTION_EVENT_IDENTITY_MISMATCH")
        require(request["mode"] == "local_historical_replay", "RESEARCH_PERMISSION_REQUIRED")
        simulated = config["reference_cuts_utc"][name]
        require(instant(request["modeled_at_utc"]) == simulated,
                "OPTION_VALUE_DATE_OR_REPLAY_CUT_MISMATCH" if name == "cash_delivery" else "OPTION_EVENT_CLOCK_MISMATCH")
        fields = {"kind", "instrument_id", "target_id", "mode", "modeled_at_utc", "reference_sha256"}
        if name in {"open", "mark"}:
            quote = terms["quote"]
            price = Decimal(quote["ask"]) if name == "open" else (Decimal(quote["ask"]) + Decimal(quote["bid"])) / 2
            fields.add("option_points")
            require(isinstance(request["option_points"], str) and Decimal(request["option_points"]) == price,
                    "OPTION_QUOTE_PRICE_CHANGED")
            source = hash_body(quote)
        elif name == "expiry":
            settlement = terms["cash_settlement_reference"]
            fields.add("set_value")
            require(isinstance(request["set_value"], str) and Decimal(request["set_value"]) == Decimal(settlement["value"]),
                    "OPTION_SET_VALUE_CHANGED")
            source = hash_body(settlement)
        else:
            source = previous["ledger_id"]
        require(set(request) == fields and request["reference_sha256"] == source,
                "OPTION_EVENT_REFERENCE_OR_FIELDS_INVALID")
        working = {"terms": terms, "contracts": 1, "assumed_fees_cents": policy["assumed_fees_cents"]}
        delta = transition(simulated[:10], name, working, previous)
        balances = {**old, **delta["balances"]}
    seq = previous["event_upper_seq"] + 1 if previous else 0
    require(all(type(v) is int and v >= 0 for v in balances.values()), "OPTION_ACCOUNT_BALANCE_INVALID")
    nav = sum(balances[key] for key in ("available_cash_cents", "settlement_receivable_cents", "option_mark_cents"))
    row = {"run_id": config["run_id"], "account_id": config["account_id"], "instrument_id": INSTRUMENT,
           "scope": SCOPE, "event_upper_seq": seq, "kind": name, "as_of": simulated, "business_date": simulated[:10],
           "recorded_at_utc": at, "previous_ledger_id": previous["ledger_id"] if previous else None,
           "request_sha256": hash_body(request), "native_evidence": dict(UNKNOWN), **balances,
           "available_cash_delta_cents": balances["available_cash_cents"] - old["available_cash_cents"],
           "receivable_delta_cents": balances["settlement_receivable_cents"] - old["settlement_receivable_cents"],
           "fees_to_date_cents": policy["assumed_fees_cents"], "nav_cents": nav}
    if name == "expiry":
        row["detail"] = {"lifecycle_status": delta["lifecycle_status"]}
    if name == "cash_delivery":
        require(previous["nav_cents"] == nav, "CASH_DELIVERY_MUST_PRESERVE_NAV")
    return {**row, "ledger_id": hash_body(row)}


def append_event(db, config, terms, previous, request):
    recorded = clock()
    require(previous is None or recorded >= previous["recorded_at_utc"], "OPTION_LOCAL_CLOCK_REGRESSION")
    event = event_for(config, terms, previous, request, recorded)
    db.execute("INSERT INTO option_events VALUES (?,?,?,?,?,?)", (config["run_id"], event["event_upper_seq"],
               event["kind"], encoded(request), encoded(event), event["ledger_id"]))
    return {"status": "INSERTED", "event": event}


def book_from(db, terms):
    runs = db.execute("SELECT run_id,account_id,body,digest FROM option_runs").fetchall()
    require(len(runs) == 1, "OPTION_BOOK_REQUIRES_SINGLE_ADMITTED_RUN")
    meta = runs[0]
    config = json.loads(meta[2])
    require(configuration(config["target"], validate_policy(config["policy"]), terms) == config
            and (config["run_id"], config["account_id"], encoded(config), hash_body(config)) == meta,
            "OPTION_BOOK_CONFIG_BINDING_CHANGED")
    events, requests = [], []
    for seq, kind, stored, body, ledger_id in db.execute(
            "SELECT seq,kind,request,body,ledger_id FROM option_events WHERE run_id=? ORDER BY seq", (meta[0],)):
        saved, request = json.loads(body), json.loads(stored)
        require(0 <= seq < len(STEPS) and kind == STEPS[seq] and request["kind"] == kind
                and seq == len(events) and encoded(saved) == body and encoded(request) == stored,
                "OPTION_BOOK_EVENT_ORDER_INVALID")
        rebuilt = event_for(config, terms, events[-1] if events else None, request, saved["recorded_at_utc"])
        require(rebuilt == saved and ledger_id == rebuilt["ledger_id"]
                and (not events or saved["recorded_at_utc"] >= events[-1]["recorded_at_utc"]),
                "OPTION_BOOK_EVENT_BINDING_CHANGED")
        events.append(saved)
        requests.append(request)
    require(events, "OPTION_BOOK_EVENTS_MISSING")
    return config, events, requests


def connect(path, write):
    path = scoped(path)
    db = sqlite3.connect(path.as_uri() + ("?mode=rwc" if write else "?mode=ro"), uri=True, timeout=5)
    if write:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
    return db


def admit(path, envelope, policy):
    terms = accepted_terms()
    config = configuration(envelope, validate_policy(policy), terms)
    with closing(connect(path, True)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        for ddl in DDL:
            db.execute(ddl)
        if db.execute("SELECT COUNT(*) FROM option_runs").fetchone()[0]:
            prior, events, _ = book_from(db, terms)
            require(prior == config, "ALREADY_ADMITTED_DIFFERENT_OPTION_TARGET")
            return {"status": "REPLAYED", "event": events[0]}
        db.execute("INSERT INTO option_runs VALUES (?,?,?,?)",
                   (config["run_id"], config["account_id"], encoded(config), hash_body(config)))
        return append_event(db, config, terms, None, {"kind": "initial_cash", "target_id": envelope["target_id"]})


def advance(path, request):
    terms = accepted_terms()
    require(request["kind"] in STEPS[1:], "OPTION_STAGE_NOT_SUPPORTED")
    require(path.is_file(), "OPTION_RUN_NOT_ADMITTED")
    with closing(connect(path, True)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        config, events, requests = book_from(db, terms)
        for event, old in zip(events, requests, strict=True):
            if event["kind"] == request["kind"]:
                require(old == request, "OPTION_DUPLICATE_EVENT_PAYLOAD_CHANGED")
                return {"status": "REPLAYED", "event": event}
        return append_event(db, config, terms, events[-1], request)


def load_book(path):
    with closing(connect(path, False)) as db:
        db.execute("BEGIN")
        config, events, _ = book_from(db, accepted_terms())
    return {"schema": BOOK_SCHEMA, "publisher": "03", "source": "03_historical_option_sqlite_candidate",
            "run_id": config["run_id"], "scope": config["scope"], "config": config, "events": events}


def project_04(book):
    events = book["events"]
    require(events[-1]["kind"] == "cash_delivery", "OPTION_REPORT_AWAITS_VALUE_DATE_CASH_POSTING")
    points = []
    for event in events:
        if event["kind"] == "open" and next(row for row in events if row["kind"] == "mark")["as_of"] == event["as_of"]:
            continue
        at, available = event["as_of"], event["recorded_at_utc"]

        def dollars(cents):
            return f"{Decimal(cents) / 100:.2f}"

        legs = []
        for field, instrument, kind in (
            ("option_mark_cents", INSTRUMENT, "one_option_contract"),
            ("settlement_receivable_cents", "receivable:" + INSTRUMENT, "cash_settlement_receivable"),
        ):
            if event[field]:
                mark = {"price": dollars(event[field]), "as_of": at, "available_at": available,
                        "ref": event["ledger_id"]}
                legs.append({"instrument_id": instrument, "quantity": "1", "mark": mark, "kind": kind})
        points.append({"as_of": at, "available_at": available, "cash": dollars(event["available_cash_cents"]),
                       "cash_receivable": dollars(event["settlement_receivable_cents"]),
                       "event_upper_seq": event["event_upper_seq"], "positions": legs,
                       "fees_to_date": dollars(event["fees_to_date_cents"])})
    fixture = {"schema": SCHEMA, "publisher": "03", "scope": SCOPE,
               "account_id": book["config"]["account_id"], "currency": "USD", "return_basis": BASIS,
               "cash_flow_policy": "no_external_cash_flows", "cost_policy": "zero_commission_local_research_assumption",
               "valuation_basis": "spx_same_snapshot_mid_and_value_date_checkpoints",
               "execution_assumptions": {"actual_orders": False, "actual_feed_arrival_at_utc": None,
                                         "actual_set_publication_at_utc": None,
                                         "actual_cash_posting_at_utc": None,
                                         "liquidity_or_fill_availability_verified": False,
                                         "date_only_events_use_local_replay_checkpoint": True},
               "source_ledger_id": events[-1]["ledger_id"], "source_ledger_sha256": document(book)[1],
               "valuations": points}
    return {"input": fixture, "report": build_report(fixture)}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True)
    commands = cli.add_subparsers(dest="action", required=True)
    accept = commands.add_parser("admit")
    accept.add_argument("--target", required=True, type=Path)
    accept.add_argument("--policy", default=POLICY, type=Path)
    step = commands.add_parser("append")
    step.add_argument("--request", required=True, type=Path)
    commands.add_parser("read")
    commands.add_parser("report")
    args = cli.parse_args()
    try:
        if args.action == "admit":
            result = admit(args.db, read_json(args.target), read_json(args.policy))
        elif args.action == "append":
            result = advance(args.db, read_json(args.request))
        else:
            book = load_book(args.db)
            result = project_04(book) if args.action == "report" else book
        print(json.dumps(result, ensure_ascii=False))
    except (OSError, ValueError, ArithmeticError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"error": str(error)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
