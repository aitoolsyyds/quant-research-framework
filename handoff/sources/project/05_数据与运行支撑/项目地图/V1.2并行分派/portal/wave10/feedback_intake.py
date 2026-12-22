"""Receive Wave 9 historical feedback as immutable 01/02 research evidence."""
import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
WAVE9 = HERE.parent / "wave9"
WAVE9_SHA256 = "234a5b21f27d244b633496521fe9fc2f2646545f161f92da7fa5b95889956274"
TARGETS = LANES / "selection/moderator_score_reproduction"
sys.path[:0] = [str(PORTAL), str(HERE.parent), str(LANES / "selection")]
from domains.historical_performance.admitted import AdmittedHistory
from domains.user_config import replay
from history import PortalHistory
from performance import document, instant, require, timestamp
from selection import checked_bytes


RECIPIENTS = ("01", "02")
SCOPE = "historical_research_only"


def pinned_json(path, checksum):
    return json.loads(checked_bytes({"path": path, "sha256": checksum}))


def wave9_index():
    result = pinned_json(WAVE9 / "RESULT.json", WAVE9_SHA256)
    require(result["status"] == "PASS", "WAVE9_NOT_ACCEPTED")
    return result, {Path(ref["path"]).name: ref for ref in result["deliverables"]
                    if "validation-canonical-refresh" in Path(ref["path"]).parts}


@dataclass(frozen=True)
class Source:
    history_db: Path
    binding: dict
    targets: list
    report: dict
    feedback: dict


def target_versions(packet, native_book, factor):
    previous = None
    versions = []
    for period in packet["periods"]:
        envelope = period["target"]
        target = envelope["target"]
        target_id, previous, _ = replay.engine.checked_target(envelope, period["open_at"], native_book["config"], previous)
        actual = json.loads((TARGETS / f"{factor}-{target['period_id']}.json").read_bytes())
        require(actual == envelope, "ORIGINAL_02_DECISION_MISMATCH")
        require(target["factor_id"] == factor and target["execution_binding"]["judgment_version"] is None,
                "UNSUPPORTED_ORIGINATING_DECISION_BINDING")
        versions.append({"target_id": target_id, "batch_id": target["batch_id"], "decision_at": target["decision_at"],
                         "period_id": target["period_id"], "factor_id": factor,
                         "definition_version": target["definition_version"]})
    require(len(versions) == len({row["target_id"] for row in versions}) > 0
            and len({row["definition_version"] for row in versions}) == 1
            and [item["target_id"] for item in versions] == [event["target_id"] for event in native_book["events"]
                                                             if event["kind"] == "rebalance"],
            "TARGET_SET_BINDING_MISMATCH")
    return versions


def load_source(source_run_id):
    result, files = wave9_index()
    matches = [(name, row) for name, row in result["business_evidence"]["report_bindings"].items()
               if row["source_run_id"] == source_run_id]
    require(len(matches) == 1, "SOURCE_RUN_UNKNOWN")
    factor, evidence = matches[0]

    def file(name):
        ref = files[name]
        ref = {**ref, "path": PROJECT / ref["path"]}
        return ref, checked_bytes(ref)

    history_ref, _ = file("admitted_history.sqlite3")
    policy_ref, _ = file("policies.sqlite3")
    _, book_bytes = file(f"{factor}_03_admission_and_book.json")
    _, report_bytes = file(f"{factor}_04_report.json")
    _, publication_bytes = file(f"{factor}_portal_publication.json")
    checked_book = json.loads(book_bytes)
    published = json.loads(publication_bytes)
    report, feedback = json.loads(report_bytes), published["feedback"]
    admission, book = checked_book["admission"], checked_book["book"]
    run = published["history"]["run"]
    history_db = history_ref["path"]
    store = AdmittedHistory(history_db)
    require(replay.read_book(replay.shared_store(policy_ref["path"]), source_run_id) == checked_book
            and store.history(run["run_id"]) == published["history"]
            and store.feedback(run["run_id"], evidence["feedback_available_at"]) == feedback,
            "NATIVE_03_OR_PORTAL_READBACK_MISMATCH")
    require(book["run_id"] == admission["run_id"] == run["source_run_id"] == source_run_id
            and published["history"]["original_ledger"] == book
            and report == published["history"]["performance"]
            and document(book)[1] == run["source_book_sha256"] == report["source_ledger_sha256"]
            and document(admission)[1] == run["admission_sha256"]
            and book["events"][-1]["ledger_id"] == run["source_ledger_id"] == report["source_ledger_id"]
            and book["events"][-1]["event_upper_seq"] == report["event_upper_seq"] == run["event_upper_seq"],
            "SOURCE_REPORT_LEDGER_MISMATCH")
    require(run["strategy_id"] == evidence["experiment_id"] == book["config"]["strategy_id"]
            and run["policy_id"] == admission["policy_id"] == evidence["policy_id"]
            and run["policy_scope"] == admission["strategy"], "SOURCE_POLICY_OR_STRATEGY_MISMATCH")
    require(feedback["report_id"] == report["report_id"] == evidence["report_id"]
            and report["report_id"] == document({k: v for k, v in report.items() if k != "report_id"})[1]
            and feedback["feedback_id"] == document({k: v for k, v in feedback.items() if k != "feedback_id"})[1]
            and feedback["available_at"] == evidence["feedback_available_at"]
            == published["publication"]["feedback_available_at"]
            and feedback["evidence_type"] == "historical_replay_performance"
            and feedback["scope"] == report["scope"] == SCOPE
            and feedback["availability_clock"] == "wall_clock_utc"
            and feedback["hypothesis_assessment"] == "not_evaluated"
            and feedback["valuation_as_of"] == report["valuation_as_of"]
            and instant(report["valuation_as_of"]) < instant(run["registered_at"]) <= instant(feedback["available_at"]),
            "SOURCE_FEEDBACK_VERSION_MISMATCH")

    provenance = admission["research_packet"]
    catalog = pinned_json(replay.CATALOG, replay.CATALOG_SHA256)
    packet_ref = catalog["packets"][provenance["packet_sha256"]]["packet"]
    packet, exact_provenance = replay.approved_packet(PROJECT / packet_ref["path"], packet_ref["sha256"], admission["strategy"])
    require(provenance == exact_provenance, "SOURCE_PACKET_MISMATCH")
    versions = target_versions(packet, book, factor)
    binding = {"source_run_id": source_run_id, "source_ledger_id": report["source_ledger_id"],
               "source_book_sha256": report["source_ledger_sha256"], "event_upper_seq": report["event_upper_seq"],
               "policy_id": admission["policy_id"], "policy_scope": admission["strategy"], "strategy_id": run["strategy_id"],
               "report_id": report["report_id"], "feedback_id": feedback["feedback_id"],
               "target_set_sha256": document(versions)[1], "definition_version": versions[0]["definition_version"]}
    return Source(history_db, binding, versions, report, feedback)


class ReceiptStore(PortalHistory):
    def receive(self, source, consumer, as_of, *, strategy_id, report_id, policy_id, target_set_sha256, card_id=None):
        require(consumer in RECIPIENTS, "UNKNOWN_FEEDBACK_CONSUMER")
        cutoff = timestamp(as_of)
        require(instant(cutoff) <= instant(self.now()), "REPLAY_CUTOFF_IN_FUTURE")
        shown = AdmittedHistory(source.history_db).view(source.binding["source_run_id"], cutoff)
        require(shown["status"] == "available" and instant(source.feedback["available_at"]) <= instant(cutoff),
                "FEEDBACK_NOT_YET_AVAILABLE")
        require(shown["feedback"] == source.feedback and shown["report"] == source.report,
                "FEEDBACK_SNAPSHOT_MISMATCH")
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
            require(instant(recorded) >= instant(cutoff), "RECEIPT_CLOCK_REGRESSION")
            return self.put(db, "feedback_receipt", receipt_id, consumer,
                            {**observation, "received_at": recorded, "replayed_as_of": cutoff})

    def get_receipt(self, receipt_id):
        require(self.path.is_file(), "FEEDBACK_RECEIPT_UNKNOWN")
        with self.transaction() as db:
            receipt = self.read_record(db, "feedback_receipt", receipt_id, required=False)
            require(receipt is not None, "FEEDBACK_RECEIPT_UNKNOWN")
            return receipt


def receipt_path(path):
    path = Path(path)
    require(path.resolve().is_relative_to(HERE) and path.name == "feedback_receipts.sqlite3"
            and not path.is_symlink() and not path.parent.is_symlink()
            and (not path.exists() or path.is_file() and path.stat().st_nlink == 1),
            "ISOLATED_RECEIPT_DATABASE_REQUIRED")
    return path.resolve()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--receipt-db", required=True, type=Path)
    sub = cli.add_subparsers(dest="operation", required=True)
    receive = sub.add_parser("receive")
    receive.add_argument("--consumer", choices=RECIPIENTS, required=True)
    for name in ("source-run-id", "as-of", "strategy-id", "report-id", "policy-id", "target-set-sha256"):
        receive.add_argument("--" + name, required=True)
    receive.add_argument("--card-id")
    sub.add_parser("read").add_argument("--receipt-id", required=True)
    args = cli.parse_args()
    try:
        store = ReceiptStore(receipt_path(args.receipt_db))
        if args.operation == "read":
            output = store.get_receipt(args.receipt_id)
        else:
            source = load_source(args.source_run_id)
            output = store.receive(source, args.consumer, args.as_of, strategy_id=args.strategy_id, report_id=args.report_id,
                                   policy_id=args.policy_id, target_set_sha256=args.target_set_sha256, card_id=args.card_id)
    except (ValueError, KeyError, OSError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
