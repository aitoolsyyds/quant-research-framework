"""Publish 04 research performance from a specific admitted 03 SQLite book."""
import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PORTAL = HERE.parents[1]
PROJECT = PORTAL.parents[1]
CONTROL = PORTAL.parent / "项目地图/V1.2中控联调"

from domains.user_config import replay
from history import PortalHistory
from performance import document, instant, require, timestamp


API = "/api/admitted-research-history"
RUN_ID = re.compile(r"[a-f0-9]{64}")
SCOPE = replay.engine.SCOPE
BINDING_FIELDS = ("source_run_id", "source_ledger_id", "source_book_sha256", "event_upper_seq", "policy_scope",
                  "policy_id", "policy_sha256", "admission_sha256", "admitted_at", "research_packet")


def managed_database(state_dir, name):
    state_dir = Path(state_dir)
    path = state_dir / name
    require(not state_dir.is_symlink() and not path.is_symlink()
            and (not path.exists() or path.is_file() and path.stat().st_nlink == 1),
            "MANAGED_HISTORY_DATABASE_REQUIRED")
    require(not path.resolve().is_relative_to(PORTAL) or path.resolve().is_relative_to(PORTAL / "local"),
            "MANAGED_HISTORY_DATABASE_REQUIRED")
    return path.resolve()


def history_path(state_dir):
    return managed_database(state_dir, "admitted_history.sqlite3")


def ledger_tools():
    # The quote-building dependencies of the existing 04 adapter are needed only by the publisher.
    if str(CONTROL) not in sys.path:
        sys.path.insert(0, str(CONTROL))
    from historical_03_to_04 import report_inputs, verify
    return report_inputs, verify


@dataclass(frozen=True)
class Source:
    book: dict
    binding: dict
    policy: dict
    benchmarks: dict
    packet: dict


def load_source(path, run_id, upper, experiment, scope):
    require(isinstance(run_id, str) and RUN_ID.fullmatch(run_id), "INVALID_03_RUN_ID")
    store = replay.shared_store(path)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        require(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='replay_admissions'").fetchone(),
                "ADMITTED_RUN_UNKNOWN")
    readback = replay.read_book(store, run_id)
    book, receipt = readback["book"], readback["admission"]
    native = book["config"]
    provenance = receipt.get("research_packet")
    is_option = native.get("model_basis") == replay.engine.CASH_OPTION_MODEL
    require(is_option == (scope == "cash_option")
            and is_option == (native.get("asset_class") == "OPTION"), "OPTION_ADMISSION_ASSET_SCOPE_MISMATCH")
    is_etf = native.get("asset_class") == "ETF"
    require(is_etf == (scope == "etf"), "ETF_ADMISSION_ASSET_SCOPE_MISMATCH")
    require(book["source"] == "03_historical_portfolio_sqlite" and native["scope"] == SCOPE
            and native["currency"] == "USD" and (is_option or is_etf or native["fee_bps"] == 10)
            and isinstance(provenance, dict) and provenance["scope"] == SCOPE
            and book["run_id"] == receipt["run_id"] == run_id
            and isinstance(receipt.get("risk_audit"), dict)
            and receipt["risk_audit"]["observations"] == len(book["events"]), "RESEARCH_ADMISSION_REQUIRED")
    require(native["strategy_id"] == experiment == provenance["historical_experiment_id"],
            "HISTORICAL_EXPERIMENT_MISMATCH")
    require(receipt["strategy"] == scope == provenance["policy_scope"], "ADMISSION_POLICY_SCOPE_MISMATCH")
    last = book["events"][-1]
    terminal = {"liquidate"}
    if is_option:
        from historical_cash_option import TERMINAL

        terminal = TERMINAL
    require(type(upper) is int and last["event_upper_seq"] == upper and last["kind"] in terminal,
            "ADMISSION_EVENT_UPPER_SEQ_MISMATCH")
    admitted_at = timestamp(receipt["admitted_at"])
    policy = native["portal_policy"]["configuration"]
    as_of = store.state(scope, admitted_at)
    require(as_of["effective"] == policy and document(policy)[1] == receipt["policy_sha256"]
            and instant(last["as_of"]) < instant(admitted_at), "ADMISSION_POLICY_AT_COMMIT_MISMATCH")

    if is_option:
        from domains.user_config.option_research import registry_row

        row = registry_row(provenance["packet_sha256"])
    elif is_etf:
        from domains.user_config.etf_research import registry_row

        row = registry_row(provenance["packet_sha256"])
    else:
        catalog = replay.CATALOG.read_bytes()
        require(sha256(catalog).hexdigest() == replay.CATALOG_SHA256 == provenance["catalog_sha256"],
                "RESEARCH_CATALOG_SHA256_MISMATCH")
        row = json.loads(catalog)["packets"].get(provenance["packet_sha256"])
        require(row is not None, "HISTORICAL_PACKET_NOT_APPROVED")
    packet, original_provenance = replay.approved_packet(PROJECT / row["packet"]["path"],
                                                         provenance["packet_sha256"], scope, authority_at=admitted_at)
    rebuilt, limits = replay.bind_policy(packet, policy, original_provenance, native["starting_cash"])
    require(original_provenance == provenance and rebuilt["config"] == native
            and replay.engine.hash_body(rebuilt) == run_id, "ADMITTED_CANDIDATE_IDENTITY_MISMATCH")

    require(replay.engine.events_for(rebuilt) == book["events"], "ADMITTED_EVENTS_DIFFER_FROM_SOURCE")
    require(replay.audit(book["events"], limits, policy["max_positions"]) == receipt["risk_audit"],
            "ADMITTED_RISK_RECHECK_MISMATCH")

    if is_etf:
        from domains.user_config.etf_research import validate_fills

        validate_fills(rebuilt, book["events"], provenance)
        benchmarks = {}
    elif is_option:
        benchmarks = {}
    else:
        history_ref = provenance["controller_history_receipt"]
        archived = (PROJECT / history_ref["path"]).read_bytes()
        require(sha256(archived).hexdigest() == history_ref["sha256"], "HISTORICAL_ACCEPTANCE_SHA256_MISMATCH")
        history = json.loads(archived)["history"]
        require(history["run"]["source_run_id"] == provenance["source_run_id"]
                and history["run"]["strategy_id"] == experiment
                and timestamp(history["original_ledger"]["events"][0]["as_of"]) == timestamp(book["events"][0]["as_of"])
                and history["performance"]["valuation_as_of"] == timestamp(last["as_of"]), "HISTORICAL_WINDOW_MISMATCH")
        benchmarks = history["benchmark_inputs"]
    binding = {"source_run_id": run_id, "source_ledger_id": last["ledger_id"], "source_book_sha256": document(book)[1],
               "event_upper_seq": upper, "policy_scope": scope, "policy_id": receipt["policy_id"],
               "policy_sha256": receipt["policy_sha256"], "admission_sha256": document(receipt)[1],
               "admitted_at": admitted_at, "research_packet": provenance}
    return Source(book, binding, policy, benchmarks, packet)


def normalized_ledger(book, binding):
    report_inputs, _ = ledger_tools()
    ledger = report_inputs(book, binding["admitted_at"])
    ledger["admitted_source"] = binding
    return ledger


class AdmittedHistory(PortalHistory):
    def register(self, source):
        binding, policy = source.binding, source.policy
        native = source.book["config"]
        run_id = "history-" + binding["source_run_id"]
        config_id = "admitted-config-" + binding["source_run_id"]
        # Projection for the historical display. The authority remains the pinned Portal policy.
        config = {"config_id": config_id, "account_id": native["account_id"], "strategy_id": native["strategy_id"],
                  "currency": native["currency"], "budget": native["starting_cash"],
                  "max_positions": policy["max_positions"], "max_order_qty": policy["max_order_qty"],
                  "status": "effective", "saved_at": policy["saved_at"], "effective_at": policy["effective_at"],
                  "configuration_kind": "admitted_03_policy_projection", "policy_snapshot": policy}
        identity = {"run_id": run_id, "run_kind": "historical_replay", "account_id": native["account_id"],
                    "strategy_id": native["strategy_id"], "started_at": binding["admitted_at"], "opportunity": None,
                    "config_id": config_id, "config_sha256": document(config)[1], **binding}
        with self.transaction(write=True) as db:
            self.put(db, "config", config_id, config["account_id"], config)
            previous = self.read_record(db, "run", run_id, required=False)
            if previous is not None:
                require({key: value for key, value in previous.items() if key != "registered_at"} == identity,
                        "RUN_ID_CONTENT_CONFLICT")
                return previous
            recorded_at = self.now()
            require(instant(recorded_at) >= instant(binding["admitted_at"]), "REGISTRATION_BEFORE_ADMISSION")
            return self.put(db, "run", run_id, native["account_id"], {**identity, "registered_at": recorded_at})

    @staticmethod
    def verify_replay_source(run, config, normalized, source):
        binding = normalized.get("admitted_source")
        require(binding == {key: run[key] for key in BINDING_FIELDS}
                and binding["source_run_id"] == source["run_id"]
                and binding["source_book_sha256"] == document(source)[1]
                and binding["source_ledger_id"] == source["events"][-1]["ledger_id"]
                and binding["event_upper_seq"] == source["events"][-1]["event_upper_seq"]
                and normalized == normalized_ledger(source, binding), "ADMITTED_LEDGER_BINDING_MISMATCH")
        pinned = source["config"]["portal_policy"]["configuration"]
        require(pinned == config["policy_snapshot"] and document(pinned)[1] == binding["policy_sha256"]
                and binding["policy_id"] == pinned["config_id"] and run["strategy_id"] == source["config"]["strategy_id"]
                and run["account_id"] == source["config"]["account_id"]
                and config["budget"] == source["config"]["starting_cash"], "ADMITTED_POLICY_BINDING_MISMATCH")

    def publish_source(self, source):
        _, verify = ledger_tools()
        reconciled_fills = verify(source.book)
        ledger = normalized_ledger(source.book, source.binding)
        run = self.register(source)
        publication = self.publish(run["run_id"], ledger, source.book, source.benchmarks)
        history = self.history(run["run_id"])
        report, last = history["performance"], source.book["events"][-1]
        require(report["event_upper_seq"] == source.binding["event_upper_seq"]
                and report["source_ledger_id"] == last["ledger_id"]
                and report["closing_nav"] == last["nav_exact"] and report["fees"] == last["fees_to_date"]
                and instant(run["registered_at"]) <= instant(publication["feedback_available_at"]),
                "PUBLISHED_REPORT_BINDING_MISMATCH")
        return {"status": "published", "publication": publication, "reconciled_fills": reconciled_fills,
                "history": history, "feedback": self.feedback(run["run_id"], publication["feedback_available_at"])}

    def view(self, source_run_id, decision_at=None):
        require(RUN_ID.fullmatch(source_run_id), "INVALID_03_RUN_ID")
        at = timestamp(decision_at) if decision_at else self.now()
        wait = {"status": "not_yet_available", "decision_at": at}
        require(self.path.is_file(), "ADMITTED_HISTORY_UNKNOWN")
        try:
            history = self.history("history-" + source_run_id)
        except ValueError as error:
            if str(error) != "HISTORY_REFERENCE_MISSING":
                raise
            raise ValueError("ADMITTED_HISTORY_UNKNOWN") from error
        run = history["run"]
        require(run["source_run_id"] == source_run_id, "ADMITTED_LEDGER_BINDING_MISMATCH")
        if instant(run["registered_at"]) > instant(at):
            return wait
        if history["status"] != "published":
            return {**wait, "registered_at": run["registered_at"]}
        feedback = self.feedback(run["run_id"], at)
        if feedback is None:
            return {**wait, "registered_at": run["registered_at"]}
        report = history["performance"]
        require(report["report_id"] == feedback["report_id"] and report["event_upper_seq"] == run["event_upper_seq"]
                and report["source_ledger_id"] == run["source_ledger_id"]
                and report["source_ledger_sha256"] == run["source_book_sha256"]
                and instant(run["registered_at"]) <= instant(feedback["available_at"]),
                "PUBLISHED_REPORT_BINDING_MISMATCH")
        return {"status": "available", "decision_at": at, "run": run, "config": history["config"],
                "report": report, "feedback": feedback}


    def published_runs(self, decision_at=None):
        at = timestamp(decision_at) if decision_at else self.now()
        if not self.path.is_file():
            return []
        with self.transaction() as db:
            run_ids = [run_id.removeprefix("history-") for (run_id,) in db.execute(
                "SELECT id FROM portal_records WHERE kind='run' AND id LIKE 'history-%' ORDER BY id")]
        runs = []
        for run_id in run_ids:
            result = self.view(run_id, at)
            if result["status"] == "available":
                runs.append(result)
        return sorted(runs, key=lambda result: (result["feedback"]["available_at"], result["run"]["source_run_id"]),
                      reverse=True)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--state-dir", type=Path, default=PORTAL / "local")
    sub = cli.add_subparsers(dest="operation", required=True)
    publish = sub.add_parser("publish")
    publish.add_argument("--source-run-id", required=True)
    publish.add_argument("--event-upper-seq", required=True, type=int)
    publish.add_argument("--experiment-id", required=True)
    publish.add_argument("--policy-scope", required=True)
    read = sub.add_parser("read")
    read.add_argument("--source-run-id", required=True)
    read.add_argument("--decision-at")
    args = cli.parse_args()
    try:
        history = AdmittedHistory(history_path(args.state_dir))
        if args.operation == "read":
            result = history.view(args.source_run_id, args.decision_at)
        else:
            source = load_source(args.state_dir / "policies.sqlite3", args.source_run_id, args.event_upper_seq,
                                 args.experiment_id, args.policy_scope)
            result = history.publish_source(source)
    except replay.Rejected as error:
        print(json.dumps({"status": "rejected", "reason": error.code, "evidence": error.evidence}))
        raise SystemExit(2)
    except (OSError, KeyError, TypeError, ValueError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
