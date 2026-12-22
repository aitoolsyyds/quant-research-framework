"""Register 04 managed daily research feedback for the two local consumers."""

import argparse
from datetime import date
import json
from pathlib import Path
import sqlite3

from domains.opportunities import managed_open_evidence as native_01
from domains.user_config import managed_close as native, managed_increment, managed_open_sources as sources, replay
from performance import document, instant, require, timestamp

from . import feedback, managed_close


KIND = "managed_daily_feedback_receipt"


def version(row):
    return {"report_id": row["report"]["report_id"], "report_receipt_id": row["receipt_id"],
            "report_revision": row["revision"], "report_sha256": document(row["report"])[1]}


def require_current_version(state, run, strategy, session, recorded, source):
    current = managed_close.read(Path(state).resolve(), run, strategy, session, recorded)
    require(current and "report" in current and version(current) ==
            {k: source[k] for k in ("report_id", "report_receipt_id", "report_revision", "report_sha256")},
            "MANAGED_FEEDBACK_SUPERSEDED_BEFORE_RECEIPT")


def ledger_interval(db, run, row):
    close = row["native_close_receipt"]
    report = row["report"]
    start = report["valuations"][0]["event_upper_seq"]
    end = row["event_upper_seq"]
    require(type(start) is int and type(end) is int and 0 <= start < end
            and close["event_upper_seq"] == report["event_upper_seq"] == end
            and close["run_id"] == row["source_run_id"] == run
            and close["ledger_snapshot_id"] == row["ledger_snapshot_id"] == report["source_ledger_id"],
            "MANAGED_FEEDBACK_03_04_LEDGER_SCOPE_MISMATCH")
    rows = db.execute("SELECT seq,snapshot FROM portfolio_events WHERE run_id=? AND seq BETWEEN ? AND ? ORDER BY seq",
                      (run, start, end)).fetchall()
    require(len(rows) == end - start + 1, "MANAGED_FEEDBACK_MISSING_LEDGER_EVENT")
    previous = None
    body = []
    for expected, (seq, raw) in enumerate(rows, start):
        event = json.loads(raw)
        identity = event.pop("ledger_id")
        require(seq == expected == event["event_upper_seq"] and identity == replay.engine.hash_body(event)
                and (identity == close["previous_close_ledger_id"] if seq == start
                     else event["previous_ledger_id"] == previous), "MANAGED_FEEDBACK_03_EVENT_BINDING")
        event["ledger_id"] = previous = identity
        body.append(event)
    final = body[-1]
    require(final["kind"] == "daily_close" and final["ledger_id"] == row["ledger_snapshot_id"]
            and final["as_of"] == close["closed_at"] == report["valuation_as_of"]
            and final["recorded_at"] == close["recorded_at"]
            and document(final)[1] == report["source_ledger_sha256"], "MANAGED_FEEDBACK_04_CLOSE_HASH_MISMATCH")
    opened = [event for event in body[1:-1] if event["kind"] == managed_increment.EVENT_KIND]
    require(len(opened) == 1 and opened[0]["as_of"][:10] == row["session_date"],
            "MANAGED_FEEDBACK_SINGLE_ORIGINAL_03_OPEN_REQUIRED")
    return opened[0]


def verified_01(target, target_receipt, approval, publishers):
    evidence = target.get("selection_evidence", {})
    reference = evidence.get("native_01_receipt")
    if not reference:
        require(not approval.get("open_01_evidence") and publishers["scope"] != sources.CURRENT,
                "MANAGED_FEEDBACK_APPROVED_01_SOURCE_MISSING")
        return None
    authority = native_01.evidence_authority(approval, publishers, target["run_id"])
    reviewed = evidence["judgment_reviewed_at"]
    received = target_receipt["received_at"]
    require(instant(target["decision_at"]) <= instant(reviewed) <= instant(received),
            "MANAGED_FEEDBACK_01_REVIEW_CLOCK_MISMATCH")
    decisions = native_01.received_decisions(
        authority, target["session_date"], target["decision_at"], reviewed, target["earliest_execution_at"],
        received, set(target_receipt["securities"]), reference,
    )
    require(evidence["judgment_card_ids"] == {key: value["card"]["card_id"] for key, value in decisions.items()},
            "MANAGED_FEEDBACK_01_02_CARD_VERSION_MISMATCH")
    cards = [item["card"] for item in decisions.values()]
    versions = [{key: card[key] for key in ("security_id", "card_id", "native_card_id", "native_snapshot_sha256",
                 "version", "decision_at", "effective_at", "available_at", "project_received_at")} for card in cards]
    return {"source_mode": authority["native_mode"], "producer_id": authority["producer_id"],
            "signed_receipt": reference, "authority": approval["open_01_evidence"],
            "reviewed_at": reviewed, "versions": versions, "version_set_sha256": document(versions)[1]}


def bound_target(store, db, registry, approval, row, event):
    run, session, target_id = row["source_run_id"], row["session_date"], event["target_id"]
    require(approval.get("open_input_publishers") and event.get("open_input_receipts"),
            "MANAGED_FEEDBACK_ACTUAL_SIGNED_02_RECEIPT_REQUIRED")
    authority = sources.publisher_authority(registry["calendar"], approval, run)
    pair = sources.bound_pair(store, db, run, session, target_id, event["recorded_at"], authority)
    target = pair["target"]
    receipt = sources.get(store, db, run, session, sources.TARGET)
    signed = receipt["signed"]
    close = row["native_close_receipt"]
    execution = store.read_record(db, managed_increment.RECEIPT_KIND, f"{run}/{target_id}", required=False)
    links = {k: v for k, v in pair.items() if k not in ("target", "market", "target_sha256", "market_sha256")}
    require(execution and store.read_owner(db, managed_increment.RECEIPT_KIND, f"{run}/{session}") == [execution]
            and signed["payload"] == target and receipt["target_id"] == execution["target_id"] == target_id
            and target["strategy_id"] == row["strategy_id"]
            and target["expected_ledger_id"] == event["previous_ledger_id"] == execution["previous_ledger_id"]
            and target["expected_event_upper_seq"] + 1 == event["event_upper_seq"]
            and execution["run_id"] == run and execution["session_date"] == session
            and execution["policy_id"] == row["policy_id"] and execution["policy_sha256"] == row["policy_sha256"]
            and execution["risk"]["status"] == "accepted" and execution["ledger_snapshot_id"] == event["ledger_id"]
            and execution["opening_at"] == event["as_of"] and execution["recorded_at"] == event["recorded_at"]
            and execution["target_sha256"] == pair["target_sha256"] and execution["market_sha256"] == pair["market_sha256"]
            and receipt["receipt_id"] == links["target_receipt_id"]
            and execution["open_input_receipts"] == event["open_input_receipts"] == links
            and instant(receipt["registered_at"]) < instant(event["as_of"]) <= instant(event["recorded_at"])
            <= instant(close["recorded_at"]), "MANAGED_FEEDBACK_ACTUAL_02_03_VERSION_MISMATCH")
    return {
        "target_id": target_id, "target_sha256": pair["target_sha256"],
        "signed_envelope_sha256": document(signed)[1], "producer_id": signed["producer_id"],
        "target_receipt_id": receipt["receipt_id"], "target_received_at": receipt["received_at"],
        "target_registered_at": receipt["registered_at"], "target_decision_at": target["decision_at"],
        "publisher_authority_sha256": approval["open_input_publishers"]["sha256"],
        "opening_execution_receipt_sha256": document(execution)[1],
    }, verified_01(target, receipt, approval, authority[2])


def load_source(state, run, strategy, session, as_of):
    state = Path(state).resolve()
    cutoff = timestamp(as_of)
    require(native.DIGEST.fullmatch(run) and date.fromisoformat(session).isoformat() == session,
            "MANAGED_FEEDBACK_RUN_OR_SESSION_INVALID")
    row = managed_close.read(state, run, strategy, session, cutoff)
    require(row and "report" in row, "MANAGED_FEEDBACK_04_NOT_YET_AVAILABLE")
    report = row["report"]
    close = row.get("native_close_receipt")
    require(close and row["strategy"] == row["strategy_id"] == strategy and row["session_date"] == session
            and report["report_publisher"] == "04"
            and instant(close["recorded_at"]) <= instant(report["first_input_complete_at"])
            <= instant(row["registered_at"]) <= instant(cutoff), "MANAGED_FEEDBACK_ORIGINAL_04_CLOCK_MISMATCH")
    registry = native.registry()
    approval = registry["runs"].get(run)
    require(approval and approval["source_scope"] in {native.CURRENT, native.CONTROL}
            and approval["policy_id"] == row["policy_id"] == close["policy_id"]
            and approval["policy_sha256"] == row["policy_sha256"] == close["policy_sha256"],
            "MANAGED_FEEDBACK_04_POLICY_SOURCE_MISMATCH")
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        require(store.read_record(db, managed_close.NATIVE_CLOSE_KIND, managed_close.key(run, session)) == close,
                "MANAGED_FEEDBACK_NATIVE_CLOSE_RECEIPT_MISMATCH")
        opened = ledger_interval(db, run, row)
        target, judgment = bound_target(store, db, registry, approval, row, opened)
    payload = {
        "schema": "04.managed_daily_research_feedback.v1", **version(row),
        "source_run_id": run, "session_date": session, "strategy_id": strategy,
        "policy_id": row["policy_id"], "policy_sha256": row["policy_sha256"], "report_supersedes": row["supersedes"],
        "source_ledger_id": row["ledger_snapshot_id"], "ledger_event_upper_seq": row["event_upper_seq"],
        "source_ledger_sha256": report["source_ledger_sha256"], "ledger_snapshot_sha256": report["ledger_snapshot_sha256"],
        "opening_ledger_id": opened["ledger_id"], "opening_event_upper_seq": opened["event_upper_seq"],
        "opening_as_of": opened["as_of"], "opening_recorded_at": opened["recorded_at"],
        "valuation_as_of": report["valuation_as_of"], "first_input_complete_at": report["first_input_complete_at"],
        "feedback_available_at": row["registered_at"], "availability_clock": "wall_clock_utc",
        "net_return_pct": report["net_return_pct"], "max_drawdown_pct": report["max_drawdown_pct"],
        "target": target, "native_01": judgment,
        "scope": feedback.SCOPE, "evidence_type": "managed_daily_performance", "hypothesis_assessment": "not_evaluated",
    }
    return payload | {"feedback_id": document(payload)[1]}


class ManagedReceiptStore(feedback.ReceiptStore):
    """Use the original receipt database with a separate, cutoff-checked receipt kind."""

    def receive_daily(self, state, run, strategy, session, as_of, consumer, *, report_id, target_id,
                      target_receipt_id, ledger_id, policy_id, judgment_versions_sha256=None):
        require(consumer in feedback.RECIPIENTS, "UNKNOWN_FEEDBACK_CONSUMER")
        src = load_source(state, run, strategy, session, as_of)
        require(report_id == src["report_id"], "MANAGED_FEEDBACK_REPORT_VERSION_MISMATCH")
        require(target_id == src["target"]["target_id"] and target_receipt_id == src["target"]["target_receipt_id"],
                "MANAGED_FEEDBACK_02_TARGET_OR_ORIGINAL_RECEIPT_MISMATCH")
        require(ledger_id == src["source_ledger_id"] and policy_id == src["policy_id"],
                "MANAGED_FEEDBACK_SOURCE_LEDGER_OR_POLICY_MISMATCH")
        native_01_version = src["native_01"]
        expected_01 = native_01_version["version_set_sha256"] if native_01_version and consumer == "01" else None
        require(judgment_versions_sha256 == expected_01, "MANAGED_FEEDBACK_UNVERIFIED_OR_WRONG_01_VERSION")
        attachment = ("verified_native_01_version_set" if native_01_version
                      else "unlinked_historical_research_observation") if consumer == "01" else "frozen_signed_02_target"
        identity = document([KIND, consumer, src["feedback_id"]])[1]
        body = {"schema": "v12-managed-daily-feedback-receipt/1", "receipt_id": identity, "consumer": consumer,
                "status": "RESEARCH_EVIDENCE_ACCEPTED", "research_attachment": attachment,
                "decision_effect": "none", "score_effect": "none", "target_effect": "none", "training_use": "none",
                "strategy_adoption": "none", "feedback": src}
        if not self.path.exists():
            require_current_version(state, run, strategy, session, self.now(), src)
        with self.transaction(write=True) as db:
            previous = self.read_record(db, KIND, identity, required=False)
            if previous is not None:
                require(body == {k: v for k, v in previous.items()
                                 if k not in ("received_at", "receipt_clock", "replayed_as_of")},
                        "MANAGED_FEEDBACK_IMMUTABLE_RECEIPT_CONFLICT")
                return previous
            recorded = self.now()
            cutoff = timestamp(as_of)
            require(instant(src["feedback_available_at"]) <= instant(cutoff) <= instant(recorded),
                    "MANAGED_FEEDBACK_RECEIPT_CLOCK_REGRESSION")
            require_current_version(state, run, strategy, session, recorded, src)
            return self.put(db, KIND, identity, consumer,
                            body | {"received_at": recorded, "receipt_clock": self.clock_basis, "replayed_as_of": cutoff})

    def read_daily(self, consumer, at, receipt_id=None):
        require(consumer in feedback.RECIPIENTS, "UNKNOWN_FEEDBACK_CONSUMER")
        cutoff = instant(at)
        require(cutoff <= instant(self.now()), "MANAGED_FEEDBACK_READ_CUTOFF_FUTURE")
        if not self.path.is_file() or self.path.stat().st_size == 0:
            return []
        with self.transaction() as db:
            if receipt_id is None:
                rows = self.read_owner(db, KIND, consumer)
            else:
                receipt = self.read_record(db, KIND, receipt_id, required=False)
                rows = [receipt] if receipt else []
        return [row for row in rows if row["consumer"] == consumer and instant(row["received_at"]) <= cutoff]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True, type=Path)
    sub = parser.add_subparsers(dest="operation", required=True)
    inspect = sub.add_parser("inspect")
    receive = sub.add_parser("receive")
    read = sub.add_parser("read")
    for command in (inspect, receive, read):
        command.add_argument("--as-of", required=True)
    for command in (inspect, receive):
        for name in ("source-run-id", "strategy-id", "session-date"):
            command.add_argument("--" + name, required=True)
    for command in (receive, read):
        command.add_argument("--consumer", choices=feedback.RECIPIENTS, required=True)
    for name in ("report-id", "target-id", "target-receipt-id", "ledger-id", "policy-id"):
        receive.add_argument("--" + name, required=True)
    receive.add_argument("--judgment-versions-sha256")
    read.add_argument("--receipt-id", required=True)
    args = parser.parse_args()
    try:
        store = ManagedReceiptStore(feedback.receipt_path(args.state_dir))
        if args.operation == "read":
            visible = store.read_daily(args.consumer, args.as_of, args.receipt_id)
            require(visible, "MANAGED_FEEDBACK_RECEIPT_NOT_VISIBLE")
            result = visible[0]
        else:
            selector = (args.state_dir, args.source_run_id, args.strategy_id, args.session_date, args.as_of)
            if args.operation == "inspect":
                result = load_source(*selector)
            else:
                result = store.receive_daily(*selector, args.consumer, report_id=args.report_id, target_id=args.target_id,
                    target_receipt_id=args.target_receipt_id, ledger_id=args.ledger_id, policy_id=args.policy_id,
                    judgment_versions_sha256=args.judgment_versions_sha256)
    except (KeyError, OverflowError, OSError, TypeError, ValueError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": getattr(error, "code", str(error))}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
