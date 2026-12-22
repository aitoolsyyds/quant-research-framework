"""Commit a historical 03 replay inside the canonical Portal policy SQLite transaction."""
import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass
from decimal import DecimalException
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(PORTAL), str(HERE.parent / "wave6")]
from policy_replay import Rejected, audit, bind, document, engine, instant, now, require, NATIVE_STRATEGY
from domains.user_config.store import ACCOUNT, MODE, SCHEMA, SimulationPolicies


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
    strategy: str
    policy: dict
    candidate: dict
    events: list
    risk_audit: dict | None
    review: dict | None


def shared_store(path):
    path = Path(path)
    require(not path.is_symlink(), "SHARED_POLICY_DATABASE_MUST_NOT_BE_SYMLINK")
    path = path.resolve()
    require(path.is_relative_to(HERE) and path.name == "policies.sqlite3" and path.is_file(),
            "CANONICAL_WAVE7_POLICY_DATABASE_REQUIRED")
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


def effective(store, db, strategy, at, expected=None):
    require(strategy in NATIVE_STRATEGY, "UNSUPPORTED_STRATEGY_SCOPE")
    state = store.state_for(store.scope_records(db, strategy), strategy, at)
    policy = state["effective"]
    require(policy is not None, "POLICY_NOT_AVAILABLE", policy_status=state["effective_status"])
    require(policy["account_id"] == ACCOUNT and policy["mode"] == MODE and policy["strategy_id"] == strategy
            and policy["currency"] == "USD" and policy.get("draft_id")
            and policy.get("confirmation", {}).get("draft_sha256"),
            "POLICY_SCOPE_OR_CONFIRMATION_INVALID")
    if expected is not None:
        require(document(policy)[1] == document(expected)[1], "POLICY_VERSION_CHANGED",
                prepared_version=expected["config_id"], observed_version=policy["config_id"])
    return policy


def prepare(store, packet, strategy, capital=None):
    with store.transaction() as db:
        verify_namespace(store, db)
        policy = effective(store, db, strategy, now().isoformat())
    actions = {key: policy.get(key) for key in ("limit_action", "drawdown_action")}
    require(set(actions.values()) <= {"block_new", "pause_and_review"}, "UNSUPPORTED_RISK_ACTION")
    has_review = "pause_and_review" in actions.values()
    # Analysis can calculate the frozen risk outcome. This branch never produces a book
    # eligible for writing when the policy has an unresolved review requirement.
    analysis_policy = {**policy, "limit_action": "block_new", "drawdown_action": "block_new"} if has_review else policy
    candidate, limits = bind(packet, analysis_policy, strategy, capital)
    candidate["config"]["portal_policy"].update(config_id=policy["config_id"], sha256=document(policy)[1],
                                                configuration=policy)
    try:
        events = engine.events_for(candidate)
    except ValueError as exc:
        raise Rejected(str(exc), {"entry": "03.historical_portfolio.events_for"}) from exc
    checked = None
    evidence = None
    try:
        checked = audit(events, limits, candidate["config"]["max_positions"])
    except Rejected as fault:
        action = "drawdown_action" if fault.code == "DRAWDOWN_LIMIT_EXCEEDED" else "limit_action"
        if actions[action] != "pause_and_review":
            raise
        evidence = {"reason": fault.code, "details": fault.evidence, "trigger": action}
    if has_review and evidence is None:
        evidence = {"reason": "REVIEW_FLOW_UNAVAILABLE", "details": actions, "trigger": None}
    return Prepared(strategy, policy, candidate, events, checked, evidence)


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
             "strategy": prepared.strategy, "evidence": prepared.review}
    db.execute("INSERT INTO replay_review_evidence VALUES (?,?,?)", (review_id, *document(entry)))
    return entry


def commit(store, prepared, *, before_final_check=None):
    run_id = engine.hash_body(prepared.candidate)
    with transaction(store) as db:
        at = now().isoformat()
        effective(store, db, prepared.strategy, at, expected=prepared.policy)
        for sql in TRANSACTION_SCHEMA:
            db.execute(sql)
        if prepared.review:
            review = stage_review(db, prepared, run_id, at)
            if before_final_check:
                before_final_check()
            effective(store, db, prepared.strategy, now().isoformat(), expected=prepared.policy)
            return {"status": "rejected", "reason": "MANUAL_REVIEW_REQUIRED", "review": review}
        prior = db.execute("SELECT body,digest FROM replay_admissions WHERE run_id=?", (run_id,)).fetchone()
        if prior:
            receipt = checked_record(prior)
            require(receipt["policy_sha256"] == document(prepared.policy)[1], "LOCAL_ADMISSION_POLICY_MISMATCH")
            return {"status": "accepted", "replayed": True, "admission": receipt}
        stage_native(db, prepared, run_id)
        receipt = {"run_id": run_id, "policy_id": prepared.policy["config_id"],
                   "policy_sha256": document(prepared.policy)[1], "admitted_at": at,
                   "strategy": prepared.strategy, "risk_audit": prepared.risk_audit}
        db.execute("INSERT INTO replay_admissions VALUES (?,?,?)", (run_id, *document(receipt)))
        if before_final_check:
            before_final_check()
        # Recheck after native rows AND the audit row are staged. The canonical writer
        # reservation is held until commit/rollback; no other Portal mutation fits here.
        receipt["admitted_at"] = now().isoformat()
        effective(store, db, prepared.strategy, receipt["admitted_at"], expected=prepared.policy)
        db.execute("UPDATE replay_admissions SET body=?,digest=? WHERE run_id=?", (*document(receipt), run_id))
        effective(store, db, prepared.strategy, now().isoformat(), expected=prepared.policy)
    return {"status": "accepted", "replayed": False, "admission": receipt}


def read_book(store, run_id):
    with store.transaction() as db:
        verify_namespace(store, db)
        row = db.execute("SELECT body,digest FROM replay_admissions WHERE run_id=?", (run_id,)).fetchone()
        require(row is not None, "ADMITTED_RUN_UNKNOWN")
        receipt = checked_record(row)
    book = engine.load_book(store.path, run_id)
    frozen = book["config"]["portal_policy"]
    require(frozen["config_id"] == receipt["policy_id"] and document(frozen["configuration"])[1]
            == frozen["sha256"] == receipt["policy_sha256"], "PINNED_POLICY_BINDING_MISMATCH")
    return {"admission": receipt, "book": book}


def reviews(store):
    with store.transaction() as db:
        verify_namespace(store, db)
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='replay_review_evidence'").fetchone()
        if not exists:
            return []
        return [checked_record(row) for row in db.execute(
            "SELECT body,digest FROM replay_review_evidence ORDER BY review_id")]


def load_packet(path, digest):
    raw = Path(path).read_bytes()
    require(sha256(raw).hexdigest() == digest, "PACKET_SHA256_MISMATCH")
    return json.loads(raw)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--policy-db", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start")
    start.add_argument("--strategy", required=True)
    start.add_argument("--packet", type=Path, required=True)
    start.add_argument("--packet-sha256", required=True)
    start.add_argument("--capital")
    commands.add_parser("read").add_argument("--run-id", required=True)
    commands.add_parser("reviews")
    args = cli.parse_args()
    try:
        store = shared_store(args.policy_db)
        if args.command == "start":
            plan = prepare(store, load_packet(args.packet, args.packet_sha256), args.strategy, args.capital)
            result = commit(store, plan)
        elif args.command == "read":
            result = read_book(store, args.run_id)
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
