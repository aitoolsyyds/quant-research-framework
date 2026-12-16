"""Bounded Daily Stock Analysis calls for the project’s sealed MARA research run."""

from datetime import date, datetime
from hashlib import file_digest, sha256
import json
import plistlib
import subprocess
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo


MAP = Path("05_数据与运行支撑/项目地图")
REPLAY = MAP / "V1.2中控联调/historical_mvp_run_005"
CASE = MAP / "V1.2并行分派/research/wave14/mara_case.json"
MARKET_ZONE = ZoneInfo("America/New_York")


def _source(project, path):
    if path.is_absolute() or ".." in path.parts or project.resolve() != project:
        raise ValueError("DSA_INVALID_SOURCE_PATH")
    local = project / path
    target = local.resolve(strict=True)
    if target != local:
        # Only the registered mirror at the identical relative path is valid.
        spec = spec_from_file_location("quant_results_volume", project / "tools/quant_results_volume.py")
        guard = module_from_spec(spec)
        spec.loader.exec_module(guard)
        if target != guard.ROOT / path:
            raise ValueError("DSA_SOURCE_OUTSIDE_PROJECT")
        # Reading a source does not require write access to that source.
        try:
            info = plistlib.loads(subprocess.check_output(
                ["/usr/sbin/diskutil", "info", "-plist", str(guard.MOUNT)], timeout=10))
        except (OSError, subprocess.SubprocessError, plistlib.InvalidFileException) as exc:
            raise ValueError("DSA_VOLUME_UNAVAILABLE") from exc
        if (info.get("VolumeUUID") != guard.UUID or info.get("MountPoint") != str(guard.MOUNT)
                or target.stat().st_dev != guard.MOUNT.stat().st_dev or not target.is_file()):
            raise ValueError("DSA_UNVERIFIED_VOLUME")
    return target


def _read(project, path):
    raw = _source(project, path).read_bytes()
    return json.loads(raw), {"path": str(path), "sha256": sha256(raw).hexdigest()}


def _timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _ref(project, path, expected):
    with _source(project, path).open("rb") as source:
        digest = file_digest(source, "sha256").hexdigest()
    if digest != expected:
        raise ValueError("DSA source fingerprint changed")
    return {"path": str(path), "sha256": digest}


def _fixed(params):
    if params:
        raise ValueError("This DSA action uses the fixed MARA research input")


def research(project: Path, params: dict) -> dict:
    """Render an upstream data-quality report and bind it to the existing 01 card."""
    _fixed(params)
    from src.analysis_context_pack_overview import render_analysis_context_pack_overview

    case, case_ref = _read(project, CASE)
    card, card_ref = _read(project, REPLAY / "01_card.json")
    receipt, receipt_ref = _read(project, REPLAY / "02_research_receipt.json")
    if card != case["card"] or receipt["card_id"] != card["card_id"] or card["execution_eligible"]:
        raise ValueError("MARA research card or original receipt is inconsistent")
    anchor = _timestamp(card["decision_at"])
    evidence, excluded, refs = [], [], [case_ref, card_ref, receipt_ref]
    for item in case["archival_evidence"]:
        record = item["data"]
        available = _timestamp(record["available_at"])
        if available > anchor or _timestamp(record["effective_at"]) > anchor:
            excluded.append(item["id"])
            continue
        if item["id"] not in card["evidence_ids"]:
            continue
        refs.append(_ref(project, Path(record["path"]), record["sha256"]))
        evidence.append({"source_id": item["id"], "revision": record["revision"], "source": record["url"],
                         "published_at": record["published_at"], "available_at": record["available_at"],
                         "received_at": record["ingested_at"]})
    if {item["source_id"] for item in evidence} != set(card["evidence_ids"]):
        raise ValueError("MARA research citation mismatch or future evidence")
    by_id = {item["source_id"]: item for item in evidence}
    overview = render_analysis_context_pack_overview({
        "pack_version": "1.0", "created_at": receipt["received_at"],
        "subject": {"code": card["symbol"], "stock_name": "Marathon Digital Holdings", "market": "us"},
        "blocks": {"fundamentals": {"status": "available",
                                    "items": {"filing": by_id["edgar_amendment_and_class"]}},
                   "news": {"status": "available", "items": {"release": by_id["issuer_q1"]}},
                   "quote": {"status": "missing", "warnings": ["No verified execution quote at this anchor."]}},
        "metadata": {"trigger_source": "bound_marathon_archival_case", "news_result_count": len(evidence)},
    }, report_language="zh")
    if not overview or overview["counts"].get("available") != 2:
        raise ValueError("DSA did not render the evidence overview")
    return {
        "scope": "historical_research_only", "upstream_calls": ["render_analysis_context_pack_overview"],
        "input_refs": refs, "decision_at": card["decision_at"], "symbol": card["symbol"],
        "security_id": card["licensed_score_security_id"], "card_id": card["card_id"],
        "research_receipt": receipt["receipt_id"], "actual_project_received_at": receipt["received_at"],
        "evidence": evidence, "future_evidence_excluded": excluded,
        "decision": card["decision"], "supporting_evidence": card["supporting_evidence"],
        "counter_evidence": card["counter_evidence"], "buy_price_cap": card["buy_price_cap"],
        "valid_until": card["valid_until"], "invalidation_rule": card["invalidation_rule"],
        "overview": overview, "limitations": ["Original 01 archival card only. No external data, LLM or new trade signal.",
                                             "Public historical evidence timing is distinct from actual project receipt."]}


def _market_ref(project, binding):
    # Frozen market bindings may carry the original absolute project path.
    path = Path(binding["path"])
    return _ref(project, path.relative_to(project) if path.is_absolute() else path, binding["sha256"])


def evaluate(project: Path, params: dict) -> dict:
    """Evaluate one directional observation derived from a pre-existing target."""
    _fixed(params)
    from pyarrow.parquet import read_table
    from src.core.backtest_engine import BacktestEngine, EvaluationConfig

    target_record, target_ref = _read(project, REPLAY / "02_target.json")
    market, market_ref = _read(project, REPLAY / "05_market_input.json")
    binding = market["source_bindings"]
    price_ref = _market_ref(project, binding)
    attestation = _market_ref(project, binding["receipt"])
    target = target_record["target"]
    target_body = json.dumps(target, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    if sha256(target_body).hexdigest() != target_record["target_id"]:
        raise ValueError("DSA original target fingerprint changed")
    anchor_at = _timestamp(target["decision_at"])
    anchor = anchor_at.astimezone(MARKET_ZONE).date()
    forward = _timestamp(market["open_at"]).astimezone(MARKET_ZONE).date()
    security = "SHARADAR:192581"
    positions = {row["security_id"]: row for row in target["positions"]}
    if security not in positions or float(positions[security]["target_weight"]) <= 0 or (
        anchor, forward
    ) != (date(2021, 5, 28), date(2021, 6, 1)):
        raise ValueError("DSA expected the frozen positive MARA target and following NYSE/Nasdaq session")
    rows = read_table(_source(project, Path(price_ref["path"])), columns=["date", "open", "close", "high", "low",
                                                           "field_issue_mask", "zero_volume"],
                      filters=[("permaticker", "=", 192581), ("date", "in", [anchor, forward])]).to_pylist()
    if len(rows) != 2 or {row["date"] for row in rows} != {anchor, forward} or any(
        row["field_issue_mask"] or row["zero_volume"] for row in rows
    ):
        raise ValueError("DSA valuation bars are incomplete or failed source checks")
    bars = {row["date"]: SimpleNamespace(**row) for row in rows}
    result = BacktestEngine.evaluate_decision_signal(
        direction_expected="up", anchor_date=anchor, start_price=bars[anchor].close,
        forward_bars=[bars[forward]], config=EvaluationConfig(eval_window_days=1))
    if result["eval_status"] != "completed":
        raise ValueError("DSA directional outcome could not be evaluated")
    for key, value in result.items():
        if isinstance(value, date):
            result[key] = value.isoformat()
    return {
        "scope": "historical_research_only", "upstream_calls": ["BacktestEngine.evaluate_decision_signal"],
        "input_refs": [target_ref, market_ref, price_ref, attestation], "symbol": "MARA", "security_id": security,
        "decision_at": target["decision_at"], "source_target_id": target_record["target_id"],
        "observed_session": forward.isoformat(), "outcome": result,
        "limitations": ["Direction comes from the frozen positive 02 research target, not a DSA or 01 buy signal.",
                        "One close-to-close observation, with no fill, cost, or intraday ordering claim."]}


def notice(project: Path, params: dict, work: Path) -> dict:
    """Run upstream occurrence dedup only; create a report notice preview locally."""
    _fixed(params)
    from src.notification_noise import evaluate_notification_noise
    from src.services.scheduled_analysis_claim import claim_scheduled_analysis

    report, report_ref = _read(project, REPLAY / "04_report.json")
    run, run_ref = _read(project, REPLAY / "RESULT.json")
    if report["source_ledger_id"] != run["ledger_id"] or report["report_id"] != run["report_id"]:
        raise ValueError("MARA 04 notice report is not bound to the project ledger")
    session_close = datetime.combine(_timestamp(report["valuation_as_of"]).astimezone(MARKET_ZONE).date(),
                                     datetime.min.time(), MARKET_ZONE).replace(hour=16)
    config = SimpleNamespace(database_path=str(work.parent / "dsa_notice.sqlite3"), stock_list=["MARA"],
                             market_review_region="us", report_language="zh", report_type="simple")
    args = SimpleNamespace(no_notify=True, no_market_review=True, dry_run=True)
    content = f"MARA 历史研究复盘 · {session_close.date().isoformat()} · 期末净值 {report['closing_nav']} 美元"
    decision = evaluate_notification_noise(config, content=content, route_type="report", now=session_close)
    if decision.reason_code == "noise_check_failed_open":
        raise ValueError("DSA could not evaluate the local notice preview")
    claimed = claim_scheduled_analysis(config, args, session_close)
    return {
        "scope": "historical_research_only", "upstream_calls": ["evaluate_notification_noise", "claim_scheduled_analysis"],
        "input_refs": [report_ref, run_ref], "symbol": "MARA", "source_ledger_id": run["ledger_id"],
        "report_id": report["report_id"], "historical_session_close": session_close.isoformat(),
        "status": "preview_ready" if claimed else "already_prepared", "delivery": "local_preview_only",
        "content": content, "notice_gate": decision.reason_code, "external_delivery_attempts": 0,
        "limitations": ["No standing schedule, live market data, or external delivery was configured."]}
