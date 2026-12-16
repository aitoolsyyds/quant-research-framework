"""Receive managed local Portal historical feedback as immutable 01/02 research evidence."""
import argparse
from dataclasses import dataclass
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3

from . import admitted, etf_observation

from domains.user_config import replay
from history import PortalHistory
from performance import build_report, document, instant, require, timestamp


RECIPIENTS = ("01", "02")
SCOPE = "historical_research_only"


@dataclass(frozen=True)
class Source:
    cutoff: str
    binding: dict
    targets: list
    feedback: dict


def target_versions(packet, native_book):
    if native_book["config"].get("asset_class") == "OPTION":
        evidence = packet["option_evidence"]
        envelope = evidence["target"]
        target = envelope["target"]
        target_id = envelope["target_id"]
        opening_ids = [event["option_detail"]["target_id"] for event in native_book["events"]
                       if event["kind"] == "option_open"]
        require(target_id == replay.engine.hash_body(target) and opening_ids == [target_id],
                "OPTION_FEEDBACK_TARGET_BINDING_MISMATCH")
        return [{"target_id": target_id, "decision_at": target["decision_at"],
                 "target_schema_version": target["schema_version"], "instrument_id": target["instrument_id"],
                 "quantity": target["quantity"], "historical_project_received_at": evidence["target_received_at"]}]

    previous = None
    versions = []
    for period in packet["periods"]:
        envelope = period["target"]
        target = envelope["target"]
        target_id, previous, _ = replay.engine.checked_target(envelope, period["open_at"], native_book["config"], previous)
        require(target["execution_binding"]["judgment_version"] is None, "UNSUPPORTED_ORIGINATING_DECISION_BINDING")
        versions.append({"target_id": target_id, "batch_id": target["batch_id"], "decision_at": target["decision_at"],
                         "period_id": target["period_id"], "factor_id": target["factor_id"],
                         "definition_version": target["definition_version"]})
    require(len(versions) == len({row["target_id"] for row in versions}) > 0
            and len({(row["factor_id"], row["definition_version"]) for row in versions}) == 1
            and [item["target_id"] for item in versions] == [event["target_id"] for event in native_book["events"]
                                                             if event["kind"] == "rebalance"],
            "TARGET_SET_BINDING_MISMATCH")
    return versions


def load_source(state_dir, source_run_id, as_of):
    state_dir = Path(state_dir)
    require(state_dir.is_dir(), "MANAGED_PORTAL_STATE_REQUIRED")
    history = admitted.AdmittedHistory(admitted.history_path(state_dir))
    cutoff = timestamp(as_of)
    require(instant(cutoff) <= instant(history.now()), "REPLAY_CUTOFF_IN_FUTURE")
    view = history.view(source_run_id, cutoff)
    require(view["status"] == "available", "FEEDBACK_NOT_YET_AVAILABLE")
    run, report, feedback = view["run"], view["report"], view["feedback"]
    source = admitted.load_source(state_dir / "policies.sqlite3", source_run_id, run["event_upper_seq"],
                                  run["strategy_id"], run["policy_scope"])
    stored = history.history(run["run_id"])
    require(run == stored["run"] and stored["original_ledger"] == source.book
            and {key: run[key] for key in admitted.BINDING_FIELDS} == source.binding,
            "SOURCE_REPORT_LEDGER_MISMATCH")
    ledger = stored["normalized_ledger"]
    admitted.AdmittedHistory.verify_replay_source(run, stored["config"], ledger, source.book)
    require(stored["benchmark_inputs"] == source.benchmarks
            and stored["performance"] == report == build_report(ledger, source.benchmarks)
            and report["report_publisher"] == "04", "SOURCE_04_REPORT_MISMATCH")
    publication = stored["original_publication"]
    require(feedback["run_id"] == publication["run_id"] == run["run_id"]
            and feedback["report_id"] == publication["report_id"] == report["report_id"]
            and document({k: v for k, v in feedback.items() if k != "feedback_id"})[1] == feedback["feedback_id"]
            and feedback["available_at"] == publication["feedback_available_at"]
            and feedback["evidence_type"] == "historical_replay_performance"
            and feedback["scope"] == report["scope"] == SCOPE
            and feedback["availability_clock"] == publication["availability_clock"] == "wall_clock_utc"
            and feedback["hypothesis_assessment"] == "not_evaluated"
            and feedback["valuation_as_of"] == report["valuation_as_of"]
            and feedback["net_return_pct"] == report["net_return_pct"]
            and feedback["max_drawdown_pct"] == report["max_drawdown_pct"]
            and instant(report["valuation_as_of"]) < instant(run["registered_at"])
            <= instant(feedback["available_at"]) <= instant(cutoff), "SOURCE_FEEDBACK_VERSION_MISMATCH")

    versions = target_versions(source.packet, source.book)
    binding = {"source_run_id": source_run_id, "source_ledger_id": report["source_ledger_id"],
               "source_book_sha256": report["source_ledger_sha256"], "event_upper_seq": report["event_upper_seq"],
               "policy_id": run["policy_id"], "policy_scope": run["policy_scope"], "strategy_id": run["strategy_id"],
               "report_id": report["report_id"], "feedback_id": feedback["feedback_id"],
               "target_set_sha256": document(versions)[1], "definition_version": versions[0].get("definition_version")}
    return Source(cutoff, binding, versions, feedback)


class ReceiptStore(PortalHistory):
    def receive(self, source, consumer, *, strategy_id, report_id, policy_id, target_set_sha256, card_id=None):
        require(consumer in RECIPIENTS, "UNKNOWN_FEEDBACK_CONSUMER")
        binding = source.binding
        require(strategy_id == binding["strategy_id"], "FEEDBACK_STRATEGY_MISMATCH")
        require(report_id == binding["report_id"], "FEEDBACK_REPORT_VERSION_MISMATCH")
        require(policy_id == binding["policy_id"], "FEEDBACK_POLICY_VERSION_MISMATCH")
        require(target_set_sha256 == binding["target_set_sha256"], "FEEDBACK_02_TARGET_VERSION_MISMATCH")
        require(card_id is None, "NO_ORIGINATING_01_JUDGMENT")
        receipt_id = document([consumer, binding["feedback_id"], binding["target_set_sha256"]])[1]
        observation = {"schema": "v12-historical-feedback-receipt/1", "receipt_id": receipt_id, "consumer": consumer,
                       "status": "RESEARCH_EVIDENCE_ACCEPTED", "scope": SCOPE, **binding,
                       "feedback_available_at": source.feedback["available_at"], "valuation_as_of": source.feedback["valuation_as_of"],
                       "evidence_type": source.feedback["evidence_type"], "hypothesis_assessment": "not_evaluated",
                       "net_return_pct": source.feedback["net_return_pct"], "max_drawdown_pct": source.feedback["max_drawdown_pct"],
                       "originating_judgment_card_id": None, "original_target_versions": source.targets,
                       "research_attachment": "unlinked_strategy_observation" if consumer == "01" else "frozen_02_target_set",
                       "decision_effect": "none", "score_effect": "none", "target_effect": "none", "training_use": "none"}
        with self.transaction(write=True) as db:
            previous = self.read_record(db, "feedback_receipt", receipt_id, required=False)
            if previous is not None:
                require(observation == {k: v for k, v in previous.items() if k not in {"received_at", "replayed_as_of"}},
                        "RECEIPT_BINDING_CONFLICT")
                return previous
            recorded = self.now()
            require(instant(recorded) >= instant(source.cutoff), "RECEIPT_CLOCK_REGRESSION")
            return self.put(db, "feedback_receipt", receipt_id, consumer,
                            {**observation, "received_at": recorded, "replayed_as_of": source.cutoff})

    def get_receipt(self, receipt_id):
        require(self.path.is_file(), "FEEDBACK_RECEIPT_UNKNOWN")
        with self.transaction() as db:
            receipt = self.read_record(db, "feedback_receipt", receipt_id, required=False)
            require(receipt is not None, "FEEDBACK_RECEIPT_UNKNOWN")
            return receipt


    def received_by(self, feedback_id, at):
        cutoff = instant(at)
        if not self.path.is_file():
            return []
        matches = []
        with self.transaction() as db:
            for consumer in RECIPIENTS:
                for record in self.read_owner(db, "feedback_receipt", consumer):
                    if record["feedback_id"] == feedback_id and instant(record["received_at"]) <= cutoff:
                        matches.append(record)
        return matches


    def receive_research(self, case_id, card_id, target_id):
        from . import research_registration as research

        observation = research.verify_registration(case_id, card_id, target_id)
        receipt_id = observation["receipt_id"]
        with self.transaction(write=True) as db:
            previous = self.read_record(db, research.KIND, receipt_id, required=False)
            if previous is not None:
                return self.verify_research_receipt(db, research, previous)
            record = self.verify_research_receipt(db, research, {**observation, "received_at": self.now()})
            return self.put(db, research.KIND, receipt_id, "02", record)

    def verify_research_receipt(self, db, research, receipt):
        record = research.verify_receipt(receipt)
        parent_id = record.get("supplements_receipt_id")
        if parent_id is not None:
            parent = self.read_record(db, research.KIND, parent_id, required=False)
            research.verify_supplement_parent(record, parent)
        return record

    def research_receipts(self, known_as_of, receipt_id=None):
        from . import research_registration as research

        cutoff = instant(known_as_of)
        require(cutoff <= instant(self.now()), "RESEARCH_RECEIPT_CUTOFF_IN_FUTURE")
        if not self.path.is_file():
            return []
        with self.transaction() as db:
            if receipt_id is None:
                records = self.read_owner(db, research.KIND, "02")
            else:
                item = self.read_record(db, research.KIND, receipt_id, required=False)
                records = [item] if item else []
            records = [self.verify_research_receipt(db, research, item) for item in records]
        return [item for item in records if instant(item["received_at"]) <= cutoff]


    def receive_etf_observation(self, **request):
        observed = etf_observation.request(**request, now=self.now())
        receipt_id = observed["receipt_id"]
        with self.transaction(write=True) as db:
            previous = self.read_record(db, etf_observation.KIND, receipt_id, required=False)
            recorded = self.now()
            if previous is not None:
                return etf_observation.verify_stored(previous, observed, recorded)
            require(instant(recorded) >= instant(request["as_of"]), "ETF_OBSERVATION_RECEIPT_CLOCK_REGRESSION")
            row = etf_observation.verify_stored({**observed, "received_at": recorded}, observed, recorded)
            return self.put(db, etf_observation.KIND, receipt_id, "02", row)

    def etf_observations(self, known_as_of, receipt_id=None):
        cutoff, observed_now = instant(known_as_of), self.now()
        require(cutoff <= instant(observed_now), "ETF_OBSERVATION_CUTOFF_IN_FUTURE")
        if not self.path.is_file():
            return []
        with self.transaction() as db:
            if receipt_id is None:
                rows = self.read_owner(db, etf_observation.KIND, "02")
            else:
                row = self.read_record(db, etf_observation.KIND, receipt_id, required=False)
                rows = [row] if row else []
        if not rows:
            return []
        body = etf_observation.bound_body()
        checked = [etf_observation.verify_stored(row, body, observed_now) for row in rows]
        return [row for row in checked if instant(row["received_at"]) <= cutoff]


def receipt_path(state_dir):
    return admitted.managed_database(state_dir, "feedback_receipts.sqlite3")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--state-dir", type=Path, default=PORTAL_STATE)
    sub = cli.add_subparsers(dest="operation", required=True)
    inspect = sub.add_parser("inspect")
    receive = sub.add_parser("receive")
    for command in (inspect, receive):
        command.add_argument("--source-run-id", required=True)
        command.add_argument("--as-of", required=True)
    receive.add_argument("--consumer", choices=RECIPIENTS, required=True)
    for name in ("strategy-id", "report-id", "policy-id", "target-set-sha256"):
        receive.add_argument("--" + name, required=True)
    receive.add_argument("--card-id")
    sub.add_parser("read").add_argument("--receipt-id", required=True)
    annotation = sub.add_parser("receive-research")
    for name in ("case-id", "card-id", "target-id"):
        annotation.add_argument("--" + name, required=True)
    read_research = sub.add_parser("read-research")
    read_research.add_argument("--receipt-id", required=True)
    read_research.add_argument("--as-of", required=True)
    new = sub.add_parser("receive-etf-observation")
    for name in ("case-id", "candidate-sha256", "source-receipt-sha256", "security-id", "listing-mic", "currency", "as-of"):
        new.add_argument("--" + name, required=True)
    read_etf = sub.add_parser("read-etf-observation")
    read_etf.add_argument("--receipt-id", required=True)
    read_etf.add_argument("--as-of", required=True)
    args = cli.parse_args()
    try:
        store = ReceiptStore(receipt_path(args.state_dir))
        if args.operation == "receive-etf-observation":
            require(args.state_dir.is_dir(), "MANAGED_PORTAL_STATE_REQUIRED")
            output = store.receive_etf_observation(
                case_id=args.case_id, candidate_sha256=args.candidate_sha256,
                source_receipt_sha256=args.source_receipt_sha256, security_id=args.security_id,
                listing_mic=args.listing_mic, currency=args.currency, as_of=args.as_of)
        elif args.operation == "read-etf-observation":
            results = store.etf_observations(timestamp(args.as_of), args.receipt_id)
            require(results, "RESEARCH_RECEIPT_NOT_VISIBLE")
            output = results[0]
        elif args.operation == "receive-research":
            require(args.state_dir.is_dir(), "MANAGED_PORTAL_STATE_REQUIRED")
            output = store.receive_research(args.case_id, args.card_id, args.target_id)
        elif args.operation == "read-research":
            results = store.research_receipts(timestamp(args.as_of), args.receipt_id)
            require(results, "RESEARCH_RECEIPT_NOT_VISIBLE")
            output = results[0]
        elif args.operation == "read":
            output = store.get_receipt(args.receipt_id)
        else:
            source = load_source(args.state_dir, args.source_run_id, args.as_of)
            if args.operation == "inspect":
                output = {"status": "AVAILABLE", "replayed_as_of": source.cutoff, **source.binding,
                          "feedback_available_at": source.feedback["available_at"], "original_target_versions": source.targets}
            else:
                output = store.receive(source, args.consumer, strategy_id=args.strategy_id, report_id=args.report_id,
                                       policy_id=args.policy_id, target_set_sha256=args.target_set_sha256, card_id=args.card_id)
    except (ValueError, OverflowError, KeyError, TypeError, OSError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
