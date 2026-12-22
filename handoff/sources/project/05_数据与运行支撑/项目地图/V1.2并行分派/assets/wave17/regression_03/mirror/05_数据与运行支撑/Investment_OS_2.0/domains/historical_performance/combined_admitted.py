"""Read a policy-gated 2018 publication from the same two managed databases."""
from decimal import Decimal
import json

from domains.user_config import combined_replay as combined
from history import PortalHistory
from performance import build_report, document, instant, require, timestamp

from .admitted import managed_database, RUN_ID
from .data import strategy_split


PREFIX = "history-combined-"


class CombinedHistory(PortalHistory):
    def __init__(self, state_dir):
        super().__init__(managed_database(state_dir, "combined_2018_history.sqlite3"))
        self.policy_path = managed_database(state_dir, "policies.sqlite3")

    def view(self, source_run_id, decision_at=None):
        require(RUN_ID.fullmatch(source_run_id), "INVALID_03_RUN_ID")
        at = timestamp(decision_at) if decision_at else self.now()
        wait = {"status": "not_yet_available", "decision_at": at}
        require(self.path.is_file(), "ADMITTED_HISTORY_UNKNOWN")
        run_id = PREFIX + source_run_id
        with self.transaction() as db:
            registered = self.read_record(db, "run", run_id, required=False)
            require(registered is not None, "ADMITTED_HISTORY_UNKNOWN")
            require(registered["run_id"] == run_id and registered["run_kind"] == "historical_replay"
                    and registered["strategy_id"] == combined.STRATEGY, "COMBINED_04_RUN_MISMATCH")
            started = timestamp(registered["started_at"])
        if instant(started) > instant(at):
            return wait
        visible = self.feedback(run_id, at)
        if visible is None:
            return {**wait, "registered_at": started}

        archive = self.history(run_id)
        store = combined.replay.shared_store(self.policy_path)
        accepted = combined.read_admission(store, source_run_id)
        book, policy = accepted["book"], accepted["policy"]
        _, _, normalize = combined.source_pair()
        ledger = normalize(book, accepted["admitted_at"])
        benchmark_source = combined.EXEC / "wave6/published/benchmark_evidence.json"
        benchmarks = json.loads(combined.pinned(benchmark_source, combined.MARKET_SHA))["benchmarks"]
        report = archive["performance"]
        publication = archive["original_publication"]
        config = archive["config"]
        terminal = book["events"][-1]
        with self.transaction() as db:
            binding = self.read_record(db, "source_binding", run_id)
        require(binding == {"admission_sha256": document(accepted)[1], **accepted["binding"]},
                "COMBINED_04_ADMISSION_BINDING_MISMATCH")
        require(registered == archive["run"] and registered["source_run_id"] == terminal["ledger_id"]
                and registered["account_id"] == config["account_id"] == book["account_id"]
                and config["config_id"] == registered["config_id"] and config["strategy_id"] == combined.STRATEGY
                and config["effective_at"] == started and config["currency"] == "USD"
                and Decimal(config["budget"]) == sum(map(Decimal, binding["cash_by_strategy"].values()))
                and config["max_positions"] == policy["max_positions"] and config["max_order_qty"] == policy["max_order_qty"],
                "COMBINED_04_CONFIG_MISMATCH")
        require(archive["original_ledger"] == book and archive["normalized_ledger"] == ledger
                and archive["benchmark_inputs"] == benchmarks and report == build_report(ledger, benchmarks)
                and report["source_ledger_id"] == terminal["ledger_id"]
                and report["event_upper_seq"] == terminal["event_upper_seq"], "COMBINED_04_LEDGER_MISMATCH")
        require(archive["status"] == "published" and not archive["corrections"]
                and report["report_id"] == visible["report_id"] == publication["report_id"]
                and publication["run_id"] == run_id and visible["available_at"] == publication["feedback_available_at"]
                and visible["availability_clock"] == "wall_clock_utc"
                and instant(report["valuation_as_of"]) < instant(accepted["admitted_at"]) <= instant(started)
                <= instant(visible["available_at"]) <= instant(at), "COMBINED_04_PUBLICATION_MISMATCH")
        run = {**registered, "source_run_id": source_run_id, "source_ledger_id": terminal["ledger_id"],
               "admitted_at": accepted["admitted_at"], "registered_at": started, "policy_scope": combined.SCOPE,
               "policy_id": binding["policy_id"], "policy_sha256": binding["policy_sha256"]}
        return {"status": "available", "decision_at": at, "run": run, "config": config, "report": report,
                "feedback": visible, "strategy_split": strategy_split(book, report), "source_binding": binding}

    def published_runs(self, decision_at=None):
        at = timestamp(decision_at) if decision_at else self.now()
        if not self.path.is_file():
            return []
        with self.transaction() as db:
            ids = [run_id.removeprefix(PREFIX) for run_id, in db.execute(
                "SELECT id FROM portal_records WHERE kind='run' AND id GLOB ?", (PREFIX + "*",))]
        available = [self.view(run_id, at) for run_id in ids]
        return sorted((row for row in available if row["status"] == "available"),
                      key=lambda row: (row["feedback"]["available_at"], row["run"]["source_run_id"]), reverse=True)
