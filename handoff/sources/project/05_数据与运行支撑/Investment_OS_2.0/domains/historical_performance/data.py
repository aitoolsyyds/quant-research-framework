"""Project the three historical Portal stores into read-only display data."""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import file_digest, sha256
from pathlib import Path
import json
import sys
from zoneinfo import ZoneInfo

DOMAIN = Path(__file__).resolve().parent
MAP = DOMAIN.parents[2] / "项目地图"
sys.path.insert(0, str(MAP / "V1.2并行分派/portal"))
from history import PortalHistory
from performance import document, instant, percent, require, timestamp


HISTORICAL = "historical_research_only"
DEFAULT_WINDOW = "2021-05-to-08"
FACTOR_COST_RESULT = MAP / (
    "V1.2并行分派/selection/increment_and_cost_next_candidate/moderator_readback_0542/RESULT.json"
)
FACTOR_COST_SHA = "4f9e06a368b02df375beefdc3df40a83bd52704e208e4daef46333d8c0fd750d"
FACTOR_COST_MODELS = ("Mom12m", "AssetGrowth", "blend:Mom12m+AssetGrowth")
LATER_COST_RECEIPT = MAP / 'V1.2并行分派/portal/wave20_later_factor_cost_display_candidate/PUBLICATION.json'
LATER_COST_RECEIPT_SHA = '23bf921e1605a052df38e650e076bbe4b954eb58aa1614a5191e1d66658f6412'
LATER_COST_SOURCE = MAP / 'V1.2并行分派/selection/wave20_next_disjoint_window_candidate/run-002/RESULT.json'
WINDOW44_COVERAGE = MAP / 'V1.2并行分派/portal/business_first_window44_coverage/PUBLICATION.json'
WINDOW44_COVERAGE_SHA = '574b322b02861074018a0f5dacabbc27c2050fa0367b6113657a7e245c0819c2'
WINDOW44_ACTIONS = WINDOW44_COVERAGE.with_name('PUBLICATION_CORPORATE_ACTIONS.json')
WINDOW44_ACTIONS_SHA = '35d45fc524b40233e1046e148f8dcebce286c164fb8f4094f4ef904f3dbd9755'
WINDOW44_ACTIONS_RECORDED_AT = '2026-12-09T05:18:26.311973+00:00'
REPORT_FIELDS = (
    "report_id", "source_ledger_id", "ledger_snapshot_sha256", "event_upper_seq", "currency", "opening_nav",
    "closing_nav", "net_return_pct", "fees", "max_drawdown_pct", "valuation_as_of", "valuation_basis", "cost_policy",
)


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def factor_cost_comparison(as_of):
    raw = FACTOR_COST_RESULT.read_bytes()
    require(sha256(raw).hexdigest() == FACTOR_COST_SHA, "FACTOR_COST_PROOF_CHANGED")
    evidence = json.loads(raw)
    require(evidence["status"] == "BOUNDED_RESEARCH_REPLAY_NO_FORMAL_COMPARABLE_POOL"
            and evidence["official_adoption"] is False and evidence["no_actual_broker_fills"] is True,
            "FACTOR_COST_WRONG_RESEARCH_SCOPE")
    if instant(as_of) < instant(evidence["at"]):
        return None
    market_zone = ZoneInfo("America/New_York")
    windows = []
    for row in evidence["actual_research"].values():
        reports = row["reports"]
        require(set(reports) == set(FACTOR_COST_MODELS)
                and all(report["same_pool_refusal"]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
                        for report in reports.values()),
                "FACTOR_COST_MODEL_SET_OR_SCOPE_CHANGED")
        market = {report["market"]["cumulative_net_return_pct"] for report in reports.values()
                  if report["market"]["status"] == "comparable"}
        require(len(market) == 1 and all(report["market"]["status"] == "comparable" for report in reports.values()),
                "FACTOR_COST_MARKET_REPLAY_DRIFT")
        dates = [instant(row["checkpoints"][i]).astimezone(market_zone).date().isoformat() for i in (0, -1)]
        net = [reports[key]["ten_bps"]["net_total_return_pct"] for key in FACTOR_COST_MODELS]
        windows.append({"start": dates[0], "end": dates[1], "net": net, "market": market.pop()})
    require(len(windows) == 2, "FACTOR_COST_FROZEN_WINDOW_CHANGED")
    return {"recorded_at": evidence["at"], "windows": sorted(windows, key=lambda row: row["start"])}


def later_factor_cost_comparison(as_of):
    raw = LATER_COST_RECEIPT.read_bytes()
    require(sha256(raw).hexdigest() == LATER_COST_RECEIPT_SHA, "LATER_COST_RECEIPT_CHANGED")
    receipt = json.loads(raw)
    require(receipt["schema"] == "portal.04.wave20_window44_projection.v1"
            and receipt["window_order"] == 44 and receipt["scope"] == HISTORICAL
            and instant(receipt["source_not_after"]) <= instant(receipt["recorded_at"]),
            "LATER_COST_RECEIPT_SCOPE_CHANGED")
    if instant(as_of) < instant(receipt["recorded_at"]):
        return None
    ref = receipt["result"]
    source = LATER_COST_SOURCE.read_bytes()
    require(LATER_COST_SOURCE == Path(ref["path"]) and sha256(source).hexdigest() == ref["sha256"],
            "LATER_COST_RESEARCH_RESULT_CHANGED")
    choice = receipt["choice"]
    original_choice = LATER_COST_SOURCE.parents[1] / "SCOPE_SELECTION.json"
    raw_choice = original_choice.read_bytes()
    require(original_choice == Path(choice["path"]) and sha256(raw_choice).hexdigest() == choice["sha256"],
            "LATER_COST_CHOICE_CHANGED")
    span = json.loads(raw_choice)["selected"]
    evidence = json.loads(source)
    archived = evidence["strict_original_04_and_strategy"]
    design = evidence["existing_fixed_design_comparison"]
    common = design["candidate_private_accounts"]
    market_zone = ZoneInfo("America/New_York")
    dates = [instant(span[key]).astimezone(market_zone).date().isoformat() for key in ("from", "to")]
    return {
        "recorded_at": receipt["recorded_at"], "dates": dates,
        "original": [{"model": model, "net": archived[model]["net_window_return_pct"], "fees": archived[model]["fees_usd"]}
                     for model in FACTOR_COST_MODELS[:2]],
        "common": [{"model": model, "net": common[model]["read_only_native_fee_and_nav_reconciliation"]["net_total_return_pct"],
                    "fees": common[model]["read_only_native_fee_and_nav_reconciliation"]["fees_usd"]}
                   for model in (FACTOR_COST_MODELS[0], FACTOR_COST_MODELS[2])],
        "common_rejection": receipt["common_rejected_security"],
        "blend_minus_mom12m_pp": design["blend_minus_each_comparable_single_net_pp"]["Mom12m"],
        "market": archived["Mom12m"]["market_window_return_pct"], "same_pool": receipt["same_pool"],
    }


def window44_coverage(as_of, official):
    if instant(as_of) >= instant(WINDOW44_ACTIONS_RECORDED_AT):
        return window44_actions_coverage(official)
    raw = WINDOW44_COVERAGE.read_bytes()
    require(sha256(raw).hexdigest() == WINDOW44_COVERAGE_SHA, "WINDOW44_COVERAGE_PUBLICATION_CHANGED")
    publication = json.loads(raw)
    require(publication["schema"] == "portal.window44-isolated-coverage.v1" and publication["window_order"] == 44,
            "WINDOW44_COVERAGE_SCOPE_CHANGED")
    if instant(as_of) < instant(publication["recorded_at"]):
        return None
    ref = publication["result"]
    raw = (MAP / "V1.2并行分派" / ref["path"]).read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "WINDOW44_COVERAGE_EVIDENCE_CHANGED")
    evidence = json.loads(raw)
    formal = {month: counts["missing"] for month, counts in official.items()}
    require(evidence["status"] == "FOUR_FIXED_CASH_RIGHTS_ORIGINAL_04_ISOLATED_READBACK"
            and evidence["mask"] == "retrospective_economic_receivables_only"
            and evidence["formal_rows_added"] == 0 and evidence["strict_same_pool_return"] is None
            and evidence["formal_missing"] == formal
            and instant(evidence["first_overlay_available_at"]) <= instant(publication["recorded_at"]),
            "WINDOW44_COVERAGE_FORMAL_SCOPE_CHANGED")
    reports = evidence["native_04"]
    left, right = (reports[model]["periods"] for model in FACTOR_COST_MODELS[:2])
    require(left == right and set(left) == set(formal), "WINDOW44_COVERAGE_MODELS_DISAGREE")
    rows = []
    for month in sorted(formal):
        period = left[month]
        require(0 <= period["after"] <= period["before"] <= formal[month]
                and period["before"] - period["after"] == len(period["removed"])
                and period["native_verdict"]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING",
                "WINDOW44_COVERAGE_COUNT_CHANGED")
        rows.append({"month": month, "formal": formal[month], "before": period["before"], "after": period["after"]})
    return {"recorded_at": publication["recorded_at"], "months": rows}


def window44_actions_coverage(official):
    raw = WINDOW44_ACTIONS.read_bytes()
    require(sha256(raw).hexdigest() == WINDOW44_ACTIONS_SHA, "WINDOW44_COVERAGE_PUBLICATION_CHANGED")
    publication = json.loads(raw)
    require(publication["schema"] == "portal.window44-isolated-coverage.v2"
            and publication["window_order"] == 44
            and publication["recorded_at"] == WINDOW44_ACTIONS_RECORDED_AT,
            "WINDOW44_COVERAGE_SCOPE_CHANGED")
    ref = publication["result"]
    raw = (MAP / "V1.2并行分派" / ref["path"]).read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "WINDOW44_COVERAGE_EVIDENCE_CHANGED")
    evidence = json.loads(raw)
    formal = {month: counts["missing"] for month, counts in official.items()}
    require(evidence["status"] == "THREE_COMMON_SHARE_CORPORATE_ACTIONS_REPLAYED_BY_ORIGINAL_04_ISOLATED"
            and evidence["window"] == 44 and evidence["formal_rows_added"] == 0
            and evidence["full_same_pool_return"] is None and evidence["formal_missing"] == sum(formal.values())
            and instant(evidence["observed_at_utc"]) <= instant(publication["recorded_at"]),
            "WINDOW44_COVERAGE_FORMAL_SCOPE_CHANGED")
    reports = evidence["original_04"]
    left, right = (reports[model]["periods"] for model in FACTOR_COST_MODELS[:2])
    require(left == right and set(left) == set(formal), "WINDOW44_COVERAGE_MODELS_DISAGREE")
    rows = []
    for month in sorted(formal):
        period = left[month]
        before, after = period["isolated_before"], period["isolated_after"]
        verdict = period["original_04"]
        require(0 <= after <= before <= period["formal_missing"] == formal[month]
                and before - after == len(set(period["only_removed"]))
                and after == len(set(verdict["missing_members"]))
                and verdict["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING",
                "WINDOW44_COVERAGE_COUNT_CHANGED")
        rows.append({"month": month, "formal": formal[month], "before": before, "after": after})
    require(sum(row["before"] for row in rows) == evidence["isolated_missing_before"]
            and sum(row["after"] for row in rows) == evidence["isolated_missing_after"],
            "WINDOW44_COVERAGE_TOTAL_CHANGED")
    return {"recorded_at": publication["recorded_at"], "months": rows, "includes_stock_conversion": True}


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
    base = (MAP / "V1.2中控联调").resolve()
    by_key, checked_histories = {}, {}
    for row in rows:
        directory = (base / row["directory"]).resolve()
        require(directory != base and directory.is_relative_to(base), "SOURCE_DIRECTORY_INVALID")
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
    require(catalog[window].get("default_strategy", "combined") in entries, "WINDOW_DEFAULT_SOURCE_MISSING")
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


def single_view(entry, decision_at=None, *, include_workspace=False):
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
    assumptions = report["execution_assumptions"]
    if "position_cap_pct" in assumptions:
        response["report"]["position_limit"] = {
            "cap_pct": assumptions["position_cap_pct"],
            "peak_pct": assumptions["peak_observed_position_pct"],
        }
    if entry.key == "combined":
        response["strategy_split"] = strategy_split(ledger, report)
    response["feedback"] = {"status": "available", "feedback": feedback}
    if include_workspace:
        from .workspace_snapshot import historical_snapshot

        response["workspace"] = historical_snapshot(entry, run, pinned, report, ledger, feedback)
    entry.check_source()
    return response
