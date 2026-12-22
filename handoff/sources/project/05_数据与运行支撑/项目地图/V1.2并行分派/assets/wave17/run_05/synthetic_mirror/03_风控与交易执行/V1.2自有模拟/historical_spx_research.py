"""Opt-in 03 replay of explicitly bound SPX research contracts."""
import argparse
from contextlib import closing
from dataclasses import dataclass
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
PROJECT = HERE.parents[1]
LANES = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派"
ISOLATION = LANES / "execution/wave17"
VALIDATED_FIXTURE = LANES / "execution/wave16"
RESEARCH = LANES / "research/wave4"
ACCEPTED = RESEARCH / "moderator_recheck"
POLICY = VALIDATED_FIXTURE / "policy.json"
FIXTURES = VALIDATED_FIXTURE / "moderator_recheck/fixtures"
FIXTURE_SHA = {
    "target": "75c6f40c9259d7fbeb9e79744a9f14ec39d5338faaa909ebc98aa25f225bcdaf",
    "open": "bced85b5ed79cb2d85ff71d20aed2ef7542307b12ffad5ff283a4ba4b324aadd",
    "mark": "aaffc7fa172618d58b4b88c734c447dde82a976e80da8bb63c3bf1fdd65edbef",
    "expiry": "e09b0eca359443490b77382adccfaf5f887ca99848b36579e5df504d9308ec24",
    "cash_delivery": "998150804f7643cc2f309fa47055753c3c4672427c8a1b28162e2393d52b9498",
}
FIXED_TARGET_ID = "37447433a9f5e09900a5a44610a8da4a455a2b8a5c2a907ea65a50111f86028e"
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
sys.path.insert(0, str(RESEARCH))
from historical_portfolio import SCOPE
from paper_ledger import encoded, hash_body, instant, require
from option_replay import transition

DDL = (
    """CREATE TABLE IF NOT EXISTS option_runs(
       run_id TEXT PRIMARY KEY, account_id TEXT NOT NULL UNIQUE, body TEXT NOT NULL, digest TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS option_events(
       run_id TEXT NOT NULL REFERENCES option_runs(run_id), seq INTEGER NOT NULL, kind TEXT NOT NULL,
       request TEXT NOT NULL, body TEXT NOT NULL, ledger_id TEXT NOT NULL UNIQUE,
       PRIMARY KEY(run_id,seq), UNIQUE(run_id,kind))""",
)


@dataclass(frozen=True)
class ResearchSeries:
    instrument: str
    right: str
    publisher: str
    output: Path
    evidence: Path
    evidence_sha: str
    evidence_key: str
    receipt: Path
    receipt_sha: str
    receipt_status: str
    policy: Path
    policy_sha: str
    fixtures: Path
    fixture_sha: dict[str, str]
    target_id: str


LEGACY = ResearchSeries(
    INSTRUMENT, "call", "wave16_local_research_fixture", ISOLATION,
    ACCEPTED / "evidence.json", EVIDENCE_SHA, "spx",
    ACCEPTED / "verification.json", ACCEPTANCE_SHA, "PASS_BOUNDED_OPTION_REPLAY",
    POLICY, POLICY_FILE_SHA, FIXTURES, FIXTURE_SHA, FIXED_TARGET_ID,
)
SECOND_ROOT = LANES / "assets/wave8"
SECOND_FIXTURES = SECOND_ROOT / "fixture"
SECOND = ResearchSeries(
    "OSI:SPX   231020P04490000", "put", "wave8_local_research_fixture", SECOND_ROOT,
    SECOND_FIXTURES / "evidence.json", "fc5229d894ba20a03c23ed036a9439fca00f7cf7c86a76442e9a165c5cafc2e7", "spx_oct_put",
    SECOND_FIXTURES / "source_audit.json", "dc247510a5ca0f08864f7f8569980771ff948dd3a15b5b2294b647acc86886fa", "PASS_ARCHIVED_OPTION_AND_EXCHANGE_SETTLEMENT_BINDING",
    SECOND_FIXTURES / "policy.json", "69630551ff14b25f392ff1f2d9ff255b2823f25f1fa5b61e6fdc0f192de46649", SECOND_FIXTURES,
    {
        "target": "01cc08eca1974dd77a817628942d8a0e0fe04ebfd227c92eff8220666d29ae94",
        "open": "4cd7aaa2e164e0804c0eeeb98a597900edf7deb88fdbe7c93a18033bc1c481a7",
        "mark": "c3e32478cdd17a2b452d9c605bad5f812b43b5fe1720f2db43ae2bcff91d8649",
        "expiry": "19fc63691f2881bd8536ed6e50a0be7e1310f9ceccb11b106c9154372b927aaf",
        "cash_delivery": "bc86093a5ae8993cb9aafd886428a6980c4086cb46fb0c8d3ca8e4be946f20b2",
    },
    "55c567c62467b2e886cdcb5295c6b03828d61fef2412127505b15b2619ca7093",
)
SERIES = {"spx-20230915-call": LEGACY, "spx-20231020-put": SECOND}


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


def scoped(path, series=LEGACY):
    resolved = path.resolve()
    require(resolved != series.output and resolved.is_relative_to(series.output) and not path.is_symlink(),
            "RESEARCH_OUTPUT_MUST_BE_IN_ISOLATION")
    for candidate in (resolved, *(resolved.with_name(resolved.name + suffix) for suffix in ("-journal", "-wal", "-shm"))):
        require(not candidate.is_symlink() and (not candidate.exists() or candidate.stat().st_nlink == 1),
                "OUTPUT_MUST_HAVE_SINGLE_LOCAL_OWNER")
    require(resolved.name != "policies.sqlite3", "FORMAL_POLICY_DB_UNAVAILABLE_TO_RESEARCH_FIXTURE")
    return resolved


def accepted_terms(series=LEGACY):
    require(digest(series.evidence) == series.evidence_sha and digest(series.receipt) == series.receipt_sha,
            "ACCEPTED_RESEARCH_SOURCE_CHANGED")
    verified = read_json(series.receipt)
    require(verified["status"] == series.receipt_status and verified["input_packet_sha256"] == series.evidence_sha,
            "RESEARCH_VERIFICATION_BINDING_INVALID")
    terms = read_json(series.evidence)["cases"][series.evidence_key]
    osi = re.fullmatch(r"([A-Z ]{6})([0-9]{6})([CP])([0-9]{8})", terms["osi"])
    require(terms["instrument_id"] == series.instrument == "OSI:" + terms["osi"] and osi is not None,
            "SPX_OSI_IDENTITY_MISMATCH")
    root, expiry, right, strike = osi.groups()
    quote, reference = terms["quote"], terms["cash_settlement_reference"]
    require(root.rstrip() == terms["root"] == "SPX" and {"C": "call", "P": "put"}[right] == terms["right"] == series.right
            and datetime.strptime(expiry, "%y%m%d").date().isoformat() == terms["expiration"] == reference["business_date"]
            and Decimal(strike) / 1000 == Decimal(terms["strike"])
            and terms["style"] == "European" and terms["settlement_type"] == "cash_standard_am_set"
            and terms["premium_multiplier_usd"] == 100 and reference["symbol"] == "SET"
            and reference["price_type"] == "official_special_opening_quotation"
            and quote["source_first_available_at"] is None and reference["historical_publication_at_utc"] is None
            and 0 < Decimal(quote["bid"]) <= Decimal(quote["ask"]) and quote["ask_size_contracts"] >= 1,
            "SPX_REVIEWED_CONTRACT_OR_SOURCE_TERMS_MISMATCH")
    return terms


def validate_policy(policy, series=LEGACY):
    require(policy.get("allow_historical_research_model") is True
            and policy.get("allow_broker_or_exchange_order") is False
            and policy.get("allow_use_of_real_account") is False, "RESEARCH_PERMISSION_REQUIRED")
    require(digest(series.policy) == series.policy_sha and policy == read_json(series.policy)
            and policy["scope"] == SCOPE and policy["currency"] == "USD"
            and policy["instrument_id"] == series.instrument and policy["evidence_packet_sha256"] == series.evidence_sha
            and policy["accepted_evidence_receipt_sha256"] == series.receipt_sha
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


def configuration(envelope, policy, terms, series=LEGACY):
    target = envelope["target"]
    require(envelope["status"] == "TARGET" and set(envelope) == {"target", "target_id", "status"}
            and envelope["target_id"] == hash_body(target), "HISTORICAL_TARGET_HASH_MISMATCH")
    require(envelope["target_id"] == series.target_id, "RESEARCH_FIXTURE_TARGET_ID_MISMATCH")
    require(target["instrument_id"] == policy["instrument_id"] == terms["instrument_id"]
            and target["asset_class"] == policy["asset_class"], "OPTION_INSTRUMENT_NOT_ELIGIBLE")
    require(type(target["quantity"]) is int and 1 <= target["quantity"] <= policy["max_contracts"]
            and target["side"] == "buy_to_open", "OPTION_QUANTITY_OR_SIDE_NOT_ELIGIBLE")
    require(target.get("mode") == "local_historical_replay" and target.get("scope") == SCOPE,
            "RESEARCH_PERMISSION_REQUIRED")
    fixed = {"schema_version": TARGET_SCHEMA, "publisher": series.publisher,
             "asset_class": policy["asset_class"], "scope": SCOPE, "mode": "local_historical_replay",
             "strategy_id": policy["strategy_id"], "instrument_id": series.instrument, "currency": "USD",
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
            "target": envelope, "evidence_sha256": series.evidence_sha, "reference_cuts_utc": market_cuts(policy, terms)}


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
        require(request["instrument_id"] == terms["instrument_id"] and request["target_id"] == config["target"]["target_id"],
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
    row = {"run_id": config["run_id"], "account_id": config["account_id"], "instrument_id": terms["instrument_id"],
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


def book_from(db, terms, series=LEGACY):
    runs = db.execute("SELECT run_id,account_id,body,digest FROM option_runs").fetchall()
    require(len(runs) == 1, "OPTION_BOOK_REQUIRES_SINGLE_ADMITTED_RUN")
    meta = runs[0]
    config = json.loads(meta[2])
    require(configuration(config["target"], validate_policy(config["policy"], series), terms, series) == config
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


def connect(path, write, series=LEGACY):
    path = scoped(path, series)
    db = sqlite3.connect(path.as_uri() + ("?mode=rwc" if write else "?mode=ro"), uri=True, timeout=5)
    if write:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
    return db


def admit(path, envelope, policy, series=LEGACY):
    terms = accepted_terms(series)
    config = configuration(envelope, validate_policy(policy, series), terms, series)
    with closing(connect(path, True, series)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        for ddl in DDL:
            db.execute(ddl)
        if db.execute("SELECT COUNT(*) FROM option_runs").fetchone()[0]:
            prior, events, _ = book_from(db, terms, series)
            require(prior == config, "ALREADY_ADMITTED_DIFFERENT_OPTION_TARGET")
            return {"status": "REPLAYED", "event": events[0]}
        db.execute("INSERT INTO option_runs VALUES (?,?,?,?)",
                   (config["run_id"], config["account_id"], encoded(config), hash_body(config)))
        return append_event(db, config, terms, None, {"kind": "initial_cash", "target_id": envelope["target_id"]})


def advance(path, request, series=LEGACY):
    terms = accepted_terms(series)
    require(request["kind"] in STEPS[1:], "OPTION_STAGE_NOT_SUPPORTED")
    require(path.is_file(), "OPTION_RUN_NOT_ADMITTED")
    with closing(connect(path, True, series)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        config, events, requests = book_from(db, terms, series)
        for event, old in zip(events, requests, strict=True):
            if event["kind"] == request["kind"]:
                require(old == request, "OPTION_DUPLICATE_EVENT_PAYLOAD_CHANGED")
                return {"status": "REPLAYED", "event": event}
        return append_event(db, config, terms, events[-1], request)


def load_book(path, series=LEGACY):
    with closing(connect(path, False, series)) as db:
        db.execute("BEGIN")
        config, events, _ = book_from(db, accepted_terms(series), series)
    return {"schema": BOOK_SCHEMA, "publisher": "03", "source": "03_historical_option_sqlite_candidate",
            "run_id": config["run_id"], "scope": config["scope"], "config": config, "events": events,
            "formal_admission": False, "actual_historical_intake_at_utc": None}


def sealed_fixture(series=LEGACY):
    fixtures = {}
    for name, expected in series.fixture_sha.items():
        path = series.fixtures / (name + ".json")
        require(digest(path) == expected, "RESEARCH_FIXTURE_HASH_MISMATCH:" + name)
        fixtures[name] = read_json(path)
    return fixtures


def run_research(path, through, series=LEGACY):
    fixtures = sealed_fixture(series)
    seed = admit(path, fixtures["target"], read_json(series.policy), series)
    receipts = [seed]
    for stage in STEPS[1:]:
        request = fixtures[stage]
        if stage == "cash_delivery":
            request = {**request, "reference_sha256": receipts[-1]["event"]["ledger_id"]}
        receipts.append(advance(path, request, series))
        if stage == through:
            break
    return {"mode": "local_research_fixture_replay", "formal_admission": False, "requested_stage": through,
            "actions": [{"kind": row["event"]["kind"], "status": row["status"]} for row in receipts],
            "book": load_book(path, series)}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True, help="Isolated research SQLite under the chosen fixture directory.")
    cli.add_argument("--series", choices=SERIES, default="spx-20230915-call")
    commands = cli.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run")
    run.add_argument("--through", choices=STEPS[1:], default="cash_delivery")
    commands.add_parser("read")
    args = cli.parse_args()
    try:
        series = SERIES[args.series]
        result = run_research(args.db, args.through, series) if args.action == "run" else load_book(args.db, series)
        print(json.dumps(result, ensure_ascii=False))
    except (OSError, ValueError, ArithmeticError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"error": str(error)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
