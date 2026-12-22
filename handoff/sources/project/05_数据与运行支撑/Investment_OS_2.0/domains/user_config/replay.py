"""Apply a Portal policy scope to an approved, explicitly selected historical 03 packet."""
import argparse
from contextlib import closing, contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import DecimalException
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
sys.path.insert(0, str(NATIVE))
import historical_portfolio as engine
from historical_risk import FIELDS, Rejected, audit, require

from .store import ACCOUNT, MODE, SCHEMA, STRATEGIES, SimulationPolicies, document


CATALOG = HERE / "research_packets.json"
CATALOG_SHA256 = "d12ccac2f13539696fe6de84bffa280dbe55d90b05ff6ec1c28aa10ed73fa873"
RISK_DENIAL_KIND = "replay_risk_denial"
OPTION_SCOPES = {"cash_option": engine.CASH_OPTION_MODEL, "physical_option": engine.PHYSICAL_OPTION_MODEL}
TRANSACTION_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS portfolio_runs (run_id TEXT PRIMARY KEY, config TEXT NOT NULL)",
    """CREATE TABLE IF NOT EXISTS portfolio_events (
       run_id TEXT REFERENCES portfolio_runs(run_id), seq INTEGER, snapshot TEXT NOT NULL,
       PRIMARY KEY(run_id, seq))""",
    """CREATE TABLE IF NOT EXISTS replay_admissions (
       run_id TEXT PRIMARY KEY REFERENCES portfolio_runs(run_id), body TEXT NOT NULL, digest TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS replay_review_evidence (
       review_id TEXT PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL)""",
)


@dataclass
class Prepared:
    policy_scope: str
    policy: dict
    research_packet: dict
    candidate: dict
    events: list
    risk_audit: dict | None
    review: dict | None
    risk_denial: dict | None = None


def now():
    return datetime.now(timezone.utc)


def shared_store(path):
    path = Path(path)
    require(not path.is_symlink() and not path.parent.is_symlink(), "SHARED_POLICY_DATABASE_MUST_NOT_BE_SYMLINK")
    path = path.resolve()
    require(path.name == "policies.sqlite3" and path.is_file(), "CANONICAL_POLICY_DATABASE_REQUIRED")
    require(path.stat().st_nlink == 1, "SHARED_POLICY_DATABASE_HAS_MULTIPLE_LINKS")
    return SimulationPolicies(path)


def verify_namespace(store, db):
    expected = {"schema": SCHEMA, "account_id": ACCOUNT, "mode": MODE}
    require(store.read_record(db, "namespace", SCHEMA, required=False) == expected, "CANONICAL_POLICY_STORE_REQUIRED")


@contextmanager
def transaction(store):
    # Same database and the same SQLite writer reservation as SimulationPolicies.mutate.
    # Set foreign keys before BEGIN so the setting applies to this transaction.
    try:
        with closing(sqlite3.connect(store.path.as_uri() + "?mode=rw", uri=True, timeout=5)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE")
            verify_namespace(store, db)
            yield db
            # In rollback-journal mode a reader can hold up the writer's commit.
            # Abort/retry instead of waiting across an already checked deadline.
            db.execute("PRAGMA busy_timeout = 0")
    except sqlite3.OperationalError as error:
        if error.sqlite_errorcode == sqlite3.SQLITE_BUSY:
            raise Rejected("TRANSACTION_BUSY_RETRY") from error
        raise


def effective(store, db, policy_scope, at, expected=None):
    require(policy_scope in STRATEGIES, "UNSUPPORTED_POLICY_SCOPE")
    state = store.state_for(store.scope_records(db, policy_scope), policy_scope, at)
    policy = state["effective"]
    require(policy is not None, "POLICY_NOT_AVAILABLE", policy_status=state["effective_status"])
    require(policy["account_id"] == ACCOUNT and policy["mode"] == MODE and policy["strategy_id"] == policy_scope
            and policy["currency"] == "USD" and policy.get("draft_id")
            and policy.get("confirmation", {}).get("draft_sha256"),
            "POLICY_SCOPE_OR_CONFIRMATION_INVALID")
    if expected is not None:
        require(document(policy)[1] == document(expected)[1], "POLICY_VERSION_CHANGED",
                prepared_version=expected["config_id"], observed_version=policy["config_id"])
    return policy


def option_admission(policy_scope):
    if policy_scope == "physical_option":
        from . import physical_option_research

        return physical_option_research
    from . import option_research

    require(policy_scope == "cash_option", "UNSUPPORTED_OPTION_SCOPE")
    return option_research


def approved_packet(path, digest, policy_scope, *, authority_at=None):
    require(policy_scope in STRATEGIES, "UNSUPPORTED_POLICY_SCOPE", policy_scope=policy_scope)
    raw = Path(path).read_bytes()
    require(sha256(raw).hexdigest() == digest, "PACKET_SHA256_MISMATCH")
    if policy_scope in OPTION_SCOPES:
        return option_admission(policy_scope).approved_packet(raw, digest, authority_at or now().isoformat())
    if policy_scope == "etf":
        from .etf_research import approved_packet as approved_etf

        return approved_etf(raw, digest, authority_at or now().isoformat())
    catalog = CATALOG.read_bytes()
    require(sha256(catalog).hexdigest() == CATALOG_SHA256, "RESEARCH_CATALOG_SHA256_MISMATCH")
    manifest = json.loads(catalog)
    require(manifest["scope"] == engine.SCOPE, "RESEARCH_CATALOG_SCOPE_INVALID")
    row = manifest["packets"].get(digest)
    require(row is not None, "HISTORICAL_PACKET_NOT_APPROVED", packet_sha256=digest)
    require(policy_scope in row["policy_scopes"], "PACKET_POLICY_SCOPE_NOT_APPROVED",
            policy_scope=policy_scope, historical_experiment_id=row["experiment_id"])
    packet = json.loads(raw)
    config = packet["config"]
    require(config.get("asset_class") != "OPTION" and config.get("model_basis") not in engine.OPTION_MODELS,
            "OPTION_SEPARATE_APPROVAL_REQUIRED")
    require(config.get("asset_class") != "ETF", "ETF_SEPARATE_APPROVAL_REQUIRED")
    require(row["packet"]["sha256"] == digest and config["strategy_id"] == row["experiment_id"]
            and config["scope"] == engine.SCOPE and config["currency"] == "USD"
            and engine.hash_body(packet) == row["source_run_id"],
            "HISTORICAL_PACKET_IDENTITY_MISMATCH")
    acceptance = row["controller_history_receipt"]
    require(sha256((PROJECT / acceptance["path"]).read_bytes()).hexdigest() == acceptance["sha256"],
            "HISTORICAL_ACCEPTANCE_SHA256_MISMATCH")
    provenance = {"purpose": manifest["purpose"], "scope": engine.SCOPE, "packet_sha256": digest,
                  "catalog_sha256": CATALOG_SHA256, "historical_experiment_id": row["experiment_id"],
                  "source_run_id": row["source_run_id"], "policy_scope": policy_scope,
                  "controller_history_receipt": acceptance}
    return packet, provenance


def bind_policy(packet, policy, provenance, capital):
    require(type(policy.get("max_positions")) is int and policy["max_positions"] >= 0, "POLICY_POSITION_LIMIT_INVALID")
    require(all(policy.get(key) is not None for key in FIELDS), "POLICY_LIMITS_MISSING")
    limits = {key: engine.decimal(policy[key]) for key in FIELDS}
    budget = engine.decimal(policy["budget"])
    starting = engine.decimal(capital) if capital is not None else budget
    require(starting > 0 and starting == engine.dollars(starting), "SIMULATION_CAPITAL_REQUIRES_USD_CENTS")
    require(starting <= budget, "BUDGET_EXCEEDED", requested=str(starting), budget=str(budget))
    if provenance["policy_scope"] in OPTION_SCOPES:
        from .option_research import bind_policy as bind_option_policy

        bind_option_policy(policy, provenance, starting)
    if provenance["policy_scope"] == "etf":
        from .etf_research import bind_policy as bind_etf_policy

        bind_etf_policy(policy, provenance, starting)
    candidate = deepcopy(packet)
    if provenance["policy_scope"] in OPTION_SCOPES:
        candidate["config"]["option_contract"] = candidate["option_evidence"]["contract"]
    # Keep the original 03 strategy ID and historical clock in the native config.
    candidate["config"].update(
        starting_cash=str(engine.dollars(starting)),
        portal_policy={"config_id": policy["config_id"], "sha256": document(policy)[1],
                       "configuration": policy, "risk_mode": "all_or_nothing_observed_event_replay",
                       "research_packet": provenance},
    )
    return candidate, limits


def prepare(store, packet_path, packet_sha256, policy_scope, capital=None, *, expected_policy_id=None):
    packet, provenance = approved_packet(packet_path, packet_sha256, policy_scope)
    with store.transaction() as db:
        verify_namespace(store, db)
        policy = effective(store, db, policy_scope, now().isoformat())
        if expected_policy_id is not None:
            require(policy["config_id"] == expected_policy_id, "POLICY_VERSION_CHANGED",
                    prepared_version=expected_policy_id, observed_version=policy["config_id"])
    actions = {key: policy.get(key) for key in ("limit_action", "drawdown_action")}
    require(set(actions.values()) <= {"block_new", "pause_and_review"}, "UNSUPPORTED_RISK_ACTION")
    candidate, limits = bind_policy(packet, policy, provenance, capital)
    try:
        events = engine.events_for(candidate)
    except Rejected:
        raise
    except ValueError as exc:
        raise Rejected(str(exc), {"entry": "03.historical_portfolio.events_for"}) from exc
    if policy_scope == "etf":
        from .etf_research import validate_fills

        validate_fills(candidate, events, provenance)
    checked = None
    evidence = None
    denial = None
    try:
        for period in candidate.get("periods", ()):
            size = len(period["target"]["target"]["positions"])
            require(size <= policy["max_positions"], "TARGET_POSITION_LIMIT_EXCEEDED",
                    open_at=period["open_at"], observed=size, limit=policy["max_positions"])
        checked = audit(events, limits, policy["max_positions"])
    except Rejected as fault:
        action = "drawdown_action" if fault.code == "DRAWDOWN_LIMIT_EXCEEDED" else "limit_action"
        outcome = {"reason": fault.code, "details": fault.evidence, "trigger": action}
        if actions[action] == "pause_and_review":
            evidence = outcome
        elif expected_policy_id is None:
            raise
        else:
            denial = outcome
    return Prepared(policy_scope, policy, provenance, candidate, events, checked, evidence, denial)


def checked_record(row):
    value = json.loads(row[0])
    require(document(value) == tuple(row), "LOCAL_ADMISSION_INTEGRITY_FAILED")
    return value


def stage_native(db, prepared, run_id):
    require(not db.execute("SELECT 1 FROM portfolio_runs WHERE run_id=?", (run_id,)).fetchone(),
            "NATIVE_WITHOUT_POLICY_ADMISSION")
    db.execute("INSERT INTO portfolio_runs VALUES (?, ?)", (run_id, engine.encoded(prepared.candidate["config"])))
    db.executemany("INSERT INTO portfolio_events VALUES (?, ?, ?)",
                   ((run_id, event["event_upper_seq"], engine.encoded(event)) for event in prepared.events))


def stage_review(db, prepared, run_id, at):
    digest = document(prepared.policy)[1]
    review_id = document([run_id, digest, prepared.review])[1]
    old = db.execute("SELECT body,digest FROM replay_review_evidence WHERE review_id=?", (review_id,)).fetchone()
    if old:
        return checked_record(old)
    entry = {"review_id": review_id, "candidate_id": run_id, "status": "pending_manual_review",
             "execution_permitted": False, "human_decision": None, "recorded_at": at,
             "policy_id": prepared.policy["config_id"], "policy_sha256": digest,
             "strategy": prepared.policy_scope, "research_packet": prepared.research_packet,
             "evidence": prepared.review}
    db.execute("INSERT INTO replay_review_evidence VALUES (?,?,?)", (review_id, *document(entry)))
    return entry


def stage_risk_denial(store, db, prepared, candidate_id, at):
    body = {"candidate_id": candidate_id, "status": "risk_rejected", "execution_permitted": False,
            "policy_id": prepared.policy["config_id"], "policy_sha256": document(prepared.policy)[1],
            "strategy": prepared.policy_scope, "research_packet": prepared.research_packet,
            "evidence": prepared.risk_denial}
    decision_id = document(body)[1]
    prior = store.read_record(db, RISK_DENIAL_KIND, decision_id, required=False)
    entry = {**body, "decision_id": decision_id, "recorded_at": prior["recorded_at"] if prior else at}
    return store.put(db, RISK_DENIAL_KIND, decision_id, prepared.policy_scope, entry)


def read_risk_denial(store, policy_scope, decision_id, decision_at=None):
    with store.transaction() as db:
        verify_namespace(store, db)
        entry = store.read_record(db, RISK_DENIAL_KIND, decision_id, required=False)
        if entry is None or entry["strategy"] != policy_scope:
            return None
        recorded_at = entry["recorded_at"]
        if decision_at is not None and engine.utc(recorded_at) > engine.utc(decision_at):
            return None
        body = {key: value for key, value in entry.items() if key not in {"decision_id", "recorded_at"}}
        policy = effective(store, db, policy_scope, recorded_at)
        require(entry["decision_id"] == decision_id == document(body)[1]
                and entry["policy_id"] == policy["config_id"] and entry["policy_sha256"] == document(policy)[1],
                "HISTORICAL_RISK_DENIAL_BINDING_MISMATCH")
        return entry


def recheck_commit_authority(store, db, prepared, at):
    effective(store, db, prepared.policy_scope, at, expected=prepared.policy)
    if prepared.policy_scope in OPTION_SCOPES:
        option_admission(prepared.policy_scope).recheck_authority(prepared.research_packet, at)
    if prepared.policy_scope == "etf":
        from .etf_research import recheck_authority

        recheck_authority(prepared.research_packet, at)


def commit(store, prepared, *, before_final_check=None):
    run_id = engine.hash_body(prepared.candidate)
    with transaction(store) as db:
        at = now().isoformat()
        recheck_commit_authority(store, db, prepared, at)
        if prepared.risk_denial:
            entry = stage_risk_denial(store, db, prepared, run_id, at)
            if before_final_check:
                before_final_check()
            recheck_commit_authority(store, db, prepared, now().isoformat())
            outcome = entry["evidence"]
            return {"status": "rejected", "reason": outcome["reason"], "evidence": outcome["details"],
                    "decision": entry}
        for sql in TRANSACTION_SCHEMA:
            db.execute(sql)
        if prepared.review:
            review = stage_review(db, prepared, run_id, at)
            if before_final_check:
                before_final_check()
            recheck_commit_authority(store, db, prepared, now().isoformat())
            return {"status": "rejected", "reason": "MANUAL_REVIEW_REQUIRED", "review": review}
        prior = db.execute("SELECT body,digest FROM replay_admissions WHERE run_id=?", (run_id,)).fetchone()
        if prior:
            receipt = checked_record(prior)
            require(receipt["policy_sha256"] == document(prepared.policy)[1], "LOCAL_ADMISSION_POLICY_MISMATCH")
            require(receipt.get("research_packet") == prepared.research_packet, "LOCAL_RESEARCH_PACKET_MISMATCH")
            if prepared.policy_scope in OPTION_SCOPES:
                from .option_research import TARGET_RECORD

                target_id = prepared.research_packet["target_id"]
                require(store.read_record(db, TARGET_RECORD, target_id, required=False) ==
                        {"target_id": target_id, "run_id": run_id}
                        and engine.load_book(store.path, run_id)["events"] == prepared.events,
                        "OPTION_REPLAY_LEDGER_BINDING_MISMATCH")
            return {"status": "accepted", "replayed": True, "admission": receipt}
        if prepared.policy_scope in OPTION_SCOPES:
            from .option_research import TARGET_RECORD

            provenance = prepared.research_packet
            ref = provenance["sealed"]["packet"]
            raw, trusted = approved_packet(PROJECT / ref["path"], ref["sha256"], prepared.policy_scope, authority_at=at)
            require(trusted == provenance, "OPTION_APPROVAL_VERSION_CHANGED")
            rebuilt, limits = bind_policy(raw, prepared.policy, trusted, prepared.candidate["config"]["starting_cash"])
            require(rebuilt == prepared.candidate and engine.events_for(rebuilt) == prepared.events
                    and audit(prepared.events, limits, prepared.policy["max_positions"]) == prepared.risk_audit,
                    "OPTION_PREPARED_CANDIDATE_CHANGED")
            target_id = provenance["target_id"]
            require(store.read_record(db, TARGET_RECORD, target_id, required=False) is None,
                    "OPTION_TARGET_ALREADY_SETTLED", target_id=target_id)
            store.put(db, TARGET_RECORD, target_id, ACCOUNT, {"target_id": target_id, "run_id": run_id})
        stage_native(db, prepared, run_id)
        receipt = {"run_id": run_id, "policy_id": prepared.policy["config_id"],
                   "policy_sha256": document(prepared.policy)[1], "admitted_at": at,
                   "strategy": prepared.policy_scope, "research_packet": prepared.research_packet,
                   "risk_audit": prepared.risk_audit}
        db.execute("INSERT INTO replay_admissions VALUES (?,?,?)", (run_id, *document(receipt)))
        if before_final_check:
            before_final_check()
        # Recheck after native rows AND the audit row are staged. The canonical writer
        # reservation is held until commit/rollback; no other Portal mutation fits here.
        receipt["admitted_at"] = now().isoformat()
        recheck_commit_authority(store, db, prepared, receipt["admitted_at"])
        db.execute("UPDATE replay_admissions SET body=?,digest=? WHERE run_id=?", (*document(receipt), run_id))
        recheck_commit_authority(store, db, prepared, now().isoformat())
    return {"status": "accepted", "replayed": False, "admission": receipt}


def read_book(store, run_id, decision_at=None):
    with store.transaction() as db:
        verify_namespace(store, db)
        exists = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='replay_admissions'"
        ).fetchone()
        require(exists is not None, "ADMITTED_RUN_UNKNOWN")
        row = db.execute("SELECT body,digest FROM replay_admissions WHERE run_id=?", (run_id,)).fetchone()
        require(row is not None, "ADMITTED_RUN_UNKNOWN")
        receipt = checked_record(row)
        if decision_at is not None:
            require(engine.utc(receipt["admitted_at"]) <= engine.utc(decision_at), "ADMISSION_NOT_YET_AVAILABLE")
        if receipt["strategy"] in OPTION_SCOPES:
            from .option_research import TARGET_RECORD

            provenance = receipt["research_packet"]
            policy = effective(store, db, receipt["strategy"], receipt["admitted_at"])
            require(document(policy)[1] == receipt["policy_sha256"], "OPTION_POLICY_AT_ADMISSION_MISMATCH")
            target_id = provenance["target_id"]
            require(store.read_record(db, TARGET_RECORD, target_id, required=False) ==
                    {"target_id": target_id, "run_id": run_id}, "OPTION_TARGET_ADMISSION_BINDING_MISMATCH")
            option_admission(receipt["strategy"]).recheck_authority(provenance, receipt["admitted_at"])
    book = engine.load_book(store.path, run_id)
    frozen = book["config"]["portal_policy"]
    require(frozen["config_id"] == receipt["policy_id"] and document(frozen["configuration"])[1]
            == frozen["sha256"] == receipt["policy_sha256"], "PINNED_POLICY_BINDING_MISMATCH")
    require(frozen.get("research_packet") == receipt.get("research_packet"), "PINNED_RESEARCH_PACKET_MISMATCH")
    if provenance := receipt.get("research_packet"):
        require(book["config"]["strategy_id"] == provenance["historical_experiment_id"]
                and frozen["configuration"]["strategy_id"] == provenance["policy_scope"] == receipt["strategy"],
                "PINNED_RESEARCH_IDENTITY_MISMATCH")
    return {"admission": receipt, "book": book}


def reviews(store):
    with store.transaction() as db:
        verify_namespace(store, db)
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='replay_review_evidence'").fetchone()
        if not exists:
            return []
        return [checked_record(row) for row in db.execute(
            "SELECT body,digest FROM replay_review_evidence ORDER BY review_id")]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--policy-db", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start")
    start.add_argument("--policy-scope", required=True)
    start.add_argument("--packet", type=Path, required=True)
    start.add_argument("--packet-sha256", required=True)
    start.add_argument("--capital")
    start.add_argument("--expected-policy-id", help="Require this effective version and retain block-new risk evidence.")
    read = commands.add_parser("read")
    read.add_argument("--run-id", required=True)
    read.add_argument("--decision-at", help="Optional UTC cutoff for the admission record.")
    commands.add_parser("reviews")
    args = cli.parse_args()
    try:
        store = shared_store(args.policy_db)
        if args.command == "start":
            plan = prepare(store, args.packet, args.packet_sha256, args.policy_scope, args.capital,
                           expected_policy_id=args.expected_policy_id)
            result = commit(store, plan)
        elif args.command == "read":
            result = read_book(store, args.run_id, args.decision_at)
        else:
            result = {"scope": "local_non_executable_review_evidence", "items": reviews(store)}
    except Rejected as error:
        result = {"status": "rejected", "reason": error.code, "evidence": error.evidence}
    except (ValueError, TypeError, KeyError, OSError, DecimalException, sqlite3.Error) as error:
        result = {"status": "rejected", "reason": "INPUT_OR_NATIVE_ERROR", "evidence": {"error": str(error)}}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if result.get("status") == "rejected":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
