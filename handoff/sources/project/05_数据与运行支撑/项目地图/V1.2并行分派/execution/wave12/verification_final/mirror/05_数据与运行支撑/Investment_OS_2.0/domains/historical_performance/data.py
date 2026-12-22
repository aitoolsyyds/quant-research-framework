"""Project the three historical Portal stores into read-only display data."""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import file_digest
from pathlib import Path
import json
import sys

DOMAIN = Path(__file__).resolve().parent
MAP = DOMAIN.parents[2] / "项目地图"
sys.path.insert(0, str(MAP / "V1.2并行分派/portal"))
from history import PortalHistory
from performance import instant, percent, require, timestamp


HISTORICAL = "historical_research_only"
DEFAULT_WINDOW = "2021-05-to-08"
REPORT_FIELDS = (
    "report_id", "source_ledger_id", "ledger_snapshot_sha256", "event_upper_seq", "currency", "opening_nav",
    "closing_nav", "net_return_pct", "fees", "max_drawdown_pct", "valuation_as_of", "valuation_basis", "cost_policy",
)


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Entry:
    key: str
    label: str
    run_id: str
    db: Path
    digest: str

    def check_source(self):
        require(not Path(str(self.db) + "-wal").exists() and not Path(str(self.db) + "-journal").exists()
                and file_sha256(self.db) == self.digest, "SEALED_HISTORY_CHANGED")


def load_entries(rows):
    base = MAP / "V1.2中控联调"
    by_key, checked_histories = {}, {}
    for row in rows:
        directory = (base / row["directory"]).resolve()
        require(directory.parent == base.resolve(), "SOURCE_DIRECTORY_INVALID")
        entry = Entry(row["key"], row["label"], row["run_id"], directory / "history.sqlite3", row["db_sha256"])
        require(entry.key not in by_key, "SOURCE_KEY_DUPLICATE")
        entry.check_source()
        receipt_path = directory / "portal_receipt.json"
        require(file_sha256(receipt_path) == row["receipt_sha256"], "PORTAL_RECEIPT_CHANGED")
        receipt = json.loads(receipt_path.read_bytes())
        store = PortalHistory(entry.db)
        feedback = receipt["feedback"]["feedback"]
        before = (instant(feedback["available_at"]) - timedelta(microseconds=1)).isoformat()
        require(store.history(entry.run_id) == receipt["history"]
                and store.feedback(entry.run_id, feedback["available_at"]) == feedback
                and store.feedback(entry.run_id, before) is None
                and receipt["before_publication"] == {"status": "not_yet_available"}
                and feedback["availability_clock"] == "wall_clock_utc", "SOURCE_RECEIPT_MISMATCH")
        by_key[entry.key] = entry
        checked_histories[entry.key] = receipt["history"]
    return by_key, checked_histories


def sources(manifest=DOMAIN / "sources.json"):
    by_key, checked_histories = load_entries(json.loads(Path(manifest).read_bytes()))
    require(set(by_key) == {"mom12m", "assetgrowth", "combined"}, "SOURCE_STRATEGIES_MISSING")
    refs = checked_histories["combined"]["original_ledger"]["strategies"]
    for label in ("Mom12m", "AssetGrowth"):
        separate = checked_histories[label.lower()]
        require(refs[label] == {"run_id": separate["run"]["source_run_id"],
                                "account_id": separate["run"]["account_id"],
                                "book_sha256": separate["performance"]["source_ledger_sha256"]},
                "COMBINED_SOURCE_RUN_MISMATCH")
    return by_key


def windows():
    extra = json.loads((DOMAIN / "windows.json").read_bytes())
    require(DEFAULT_WINDOW not in extra, "DEFAULT_WINDOW_REPLACED")
    return {DEFAULT_WINDOW: {"label": "2021-05 至 2021-08"}, **extra}


def window_entries(window, catalog):
    if window == DEFAULT_WINDOW:
        return sources()
    entries, _ = load_entries(catalog[window]["sources"])
    require("combined" in entries, "WINDOW_COMBINED_SOURCE_MISSING")
    return entries


def strategy_split(ledger, report):
    require(ledger["source"] == "03_HISTORICAL_STRATEGY_NETTING_REPLAY", "COMBINED_SOURCE_SCOPE_MISMATCH")
    allocations = ledger["research_config"]["initial_cash_per_strategy"]
    end = ledger["events"][-1]
    require(set(allocations) == set(end["strategies"]), "COMBINED_STRATEGY_BINDING_MISMATCH")
    legs = []
    for key, funding in sorted(allocations.items()):
        leg = end["strategies"][key]["net_modeled"]
        closing = Decimal(leg["nav"])
        legs.append({"strategy": key, "source_run_id": ledger["strategies"][key]["run_id"],
                     "opening_nav": funding, "closing_nav": leg["nav"], "fees": leg["fees"],
                     "net_return_pct": percent(closing / Decimal(funding) - 1)})
    require(all(sum(Decimal(row[field]) for row in legs) == Decimal(report[field])
                for field in ("opening_nav", "closing_nav", "fees")), "COMBINED_STRATEGY_TOTAL_MISMATCH")
    return legs


def report_at(history, feedback, cutoff):
    revisions = [revision for revision in history["corrections"]
                 if instant(revision["feedback_available_at"]) <= cutoff]
    original = history["performance"]
    for revision in revisions:
        if revision["report_id"] == feedback["report_id"]:
            return revision["report"], revision["source_ledger"], revisions
    require(feedback["report_id"] == original["report_id"], "REPORT_FEEDBACK_BINDING_MISMATCH")
    return original, history["original_ledger"], revisions


def single_view(entry, decision_at=None):
    entry.check_source()
    store = PortalHistory(entry.db)
    at = timestamp(decision_at) if decision_at is not None else store.now()
    cutoff = instant(at)
    history = store.history(entry.run_id)
    run = history["run"]
    require(run["run_kind"] == "historical_replay"
            and run["account_id"] == history["config"]["account_id"]
            and run["strategy_id"] == history["config"]["strategy_id"], "HISTORY_RUN_SCOPE_MISMATCH")
    config = store.config_history(run["account_id"], run["strategy_id"], at)
    pinned = history["config"] if instant(run["started_at"]) <= cutoff else None
    if pinned is not None:
        require(pinned["config_id"] == run["config_id"] and pinned["status"] == "effective"
                and instant(pinned["effective_at"]) <= instant(run["started_at"]), "PINNED_CONFIG_NOT_EFFECTIVE")
    feedback = store.feedback(entry.run_id, at)
    response = {
        "strategy": entry.key, "label": entry.label, "run_id": entry.run_id, "scope": HISTORICAL,
        "decision_at": at, "config": pinned, "config_history": config, "report": None,
        "strategy_split": [], "feedback": {"status": "not_yet_available"},
    }
    if feedback is None:
        entry.check_source()
        return response

    report, ledger, revisions = report_at(history, feedback, cutoff)
    require(report["scope"] == feedback["scope"] == HISTORICAL
            and feedback["evidence_type"] == "historical_replay_performance"
            and feedback["availability_clock"] == "wall_clock_utc"
            and feedback["valuation_as_of"] == report["valuation_as_of"]
            and instant(report["valuation_as_of"]) < instant(run["started_at"])
            <= instant(feedback["available_at"]) <= cutoff,
            "FEEDBACK_WAS_BACKDATED_OR_MISBOUND")
    response["report"] = {
        **{key: report[key] for key in REPORT_FIELDS},
        "benchmarks": [{"kind": key, **{field: point[field] for field in (
            "status", "reason", "benchmark_id", "cumulative_net_return_pct",
            "active_return_percentage_points") if field in point}} for key, point in report["benchmarks"].items()],
        "valuations": [{field: row[field] for field in ("at", "nav", "cumulative_fees", "drawdown_pct")}
                       for row in report["valuations"]],
        "corrections": [{"report_id": revision["report_id"], "supersedes": revision["supersedes"],
                         "available_at": revision["feedback_available_at"]} for revision in revisions],
    }
    if entry.key == "combined":
        response["strategy_split"] = strategy_split(ledger, report)
    response["feedback"] = {"status": "available", "feedback": feedback}
    entry.check_source()
    return response
