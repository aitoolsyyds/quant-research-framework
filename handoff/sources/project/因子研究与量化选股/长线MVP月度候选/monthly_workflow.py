"""Capture, verify and resume a frozen monthly Nasdaq board on the results volume."""

import argparse
from datetime import datetime
import errno
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from fsds_coverage import OUT, RAW, external_output_lock, require_external_output
from history import sha
from monthly import read_panel, run
from monthly_capture_board import LIQUIDITY_GAP_FILE, execute
from monthly_eligibility_capture import EligibilityWindowElapsed, NasdaqDirectoryUnavailable, eligibility_checkpoint_path
from monthly_eligibility_capture import eligibility_directory_checkpoint_path
from monthly_eligibility_capture import capture as capture_eligibility, verify as verify_eligibility
from monthly_fiscal_capture import FiscalRefreshPending, FiscalWindowElapsed, FiscalWindowsPending
from monthly_fiscal_capture import capture as capture_fiscal, fiscal_checkpoint_path, read_capture
from monthly_quote_capture import CalendarWindowUnavailable, QuoteDatesPending, QuoteWindowElapsed
from monthly_quote_capture import capture as capture_quotes, capture_plan, checkpoint_path, now
from monthly_quote_capture import verify as verify_quotes
from monthly_sec_review import SecIssuersPending, SecWindowElapsed
from monthly_sec_review import capture as capture_sec, sec_checkpoint_path, verify as verify_sec
from prospective_holdout import load_schedule, seal
from research import write_json


def is_capacity_error(error):
    return isinstance(error, OSError) and error.errno in {errno.ENOSPC, errno.EDQUOT}


def checked_stage(path, get, check, expected, cutoff, *, can_finish_from_checkpoint=False):
    """Never replace an existing receipt or backdate a missing capture."""
    window_open = now() <= cutoff or can_finish_from_checkpoint
    if not path.exists():
        if not window_open:
            return {"status": "CAPTURE_WINDOW_ELAPSED"}, False
        try:
            get(path)
        except FileExistsError:
            if not path.is_dir():
                raise
        except NasdaqDirectoryUnavailable as exc:
            return {"status": exc.status, "required_directory_date": exc.expected,
                    "observed_directory_timestamp": exc.observed.isoformat()}, False
        except QuoteDatesPending as exc:
            result = {"status": "QUOTES_NOT_YET_AVAILABLE", "missing_dates": list(exc.dates)}
            if exc.errors:
                result["temporary_errors"] = exc.errors
            return result, False
        except FiscalWindowsPending as exc:
            return {"status": "FISCAL_WINDOWS_PENDING", "missing_windows": exc.windows}, False
        except FiscalRefreshPending as exc:
            return {"status": "FISCAL_AWAITING_PROVIDER_REFRESH", "scheduled_refresh_utc": exc.refresh.isoformat()}, False
        except SecIssuersPending as exc:
            return {"status": "SEC_ISSUERS_PENDING", "missing_issuers": exc.issuers}, False
        except (EligibilityWindowElapsed, QuoteWindowElapsed, FiscalWindowElapsed, SecWindowElapsed) as exc:
            if not path.is_dir():
                return {"status": "CAPTURE_WINDOW_ELAPSED", "reason": str(exc)}, False
    proof = check(path)
    return proof, proof["status"] == expected


def intent(month, plan, prior, amendments, trial, prospective_schedule=None, method_review=None):
    references = {}
    if prior is not None:
        references["prior_review"] = {"path": str(prior.resolve()), "csv_sha256": sha(prior),
                                      "manifest_sha256": sha(prior.with_suffix(".json"))}
    if amendments is not None:
        references["amendments"] = {"path": str(amendments.resolve()), "sha256": sha(amendments)}
    if prospective_schedule is not None:
        references["prospective_schedule"] = {"path": str(prospective_schedule.resolve()), "sha256": sha(prospective_schedule)}
    if method_review is not None:
        references["method_review"] = [str(path.resolve()) for path in method_review]
    return {"month": month, "rule_sha256": plan["rule_sha256"], "decision_cutoff_utc": plan["decision_cutoff_utc"],
            "inputs": references, "trial": trial}


def persist_state(root, result):
    require_external_output(OUT, root)
    with TemporaryDirectory(dir=root, prefix=".monthly-state-") as temporary:
        staged = Path(temporary) / "流程状态.json"
        write_json(staged, result)
        staged.replace(root / staged.name)


def existing_stage(folder):
    status = json.loads((folder / "接入状态.json").read_text())
    expected = status.get("liquidity_gap_sha256")
    if expected is not None and sha(folder / LIQUIDITY_GAP_FILE) != expected:
        raise ValueError("Liquidity gap details changed")
    return status


def incomplete_sources(output, unavailable, errors):
    if errors:
        name = next(iter(errors))
        return {**output, "phase": name, "status": "STAGE_NEEDS_ATTENTION",
                "error": errors[name], "unavailable_sources": unavailable}
    return {**output, "phase": unavailable[0], "status": "SOURCE_WINDOW_INCOMPLETE",
            "unavailable_sources": unavailable}


def resume(month, root, plan, prior, amendments, trial, prospective_schedule=None, method_review=None, *,
           prospective_schedule_sha256=None):
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    eligibility, quotes, fiscal = (root / name for name in ("资格", "行情", "财报"))
    stages = (
        ("eligibility", eligibility, lambda path: capture_eligibility(path, month),
         verify_eligibility, "MONTH_END_SOURCE_OBSERVED"),
        ("quotes", quotes, lambda path: capture_quotes(month, path),
         lambda path: verify_quotes(month, path), "RECEIVED_BY_DECISION_CUTOFF"),
        ("fiscal", fiscal, lambda path: capture_fiscal(month, path),
         lambda path: read_capture(month, path)[1], "RECEIVED_BY_DECISION_CUTOFF"),
    )
    output = {"month": month, "sources": {}, "outcomes_read": False}
    checkpoints = {"eligibility": (eligibility_checkpoint_path(eligibility), eligibility_directory_checkpoint_path(eligibility)),
                   "quotes": (checkpoint_path(quotes),), "fiscal": (fiscal_checkpoint_path(fiscal),)}
    try:
        unavailable = []
        errors = {}
        for name, path, get, check, expected in stages:
            output["phase"] = name
            require_external_output(OUT, root)
            try:
                proof, ready = checked_stage(
                    path, get, check, expected, cutoff,
                    can_finish_from_checkpoint=any(candidate.exists() for candidate in checkpoints[name]),
                )
                if ready and name == "eligibility" and proof["directory_created_at"][:10] != plan["month_end"]:
                    proof = {**proof, "status": "ELIGIBILITY_SESSION_MISMATCH"}
                    ready = False
            except (OSError, RuntimeError, ValueError, KeyError) as exc:
                if is_capacity_error(exc):
                    raise
                errors[name] = str(exc)
                proof = {"status": "SOURCE_NEEDS_ATTENTION", "error": errors[name]}
                ready = False
            output["sources"][name] = proof
            if not ready:
                unavailable.append(name)
        if "eligibility" in unavailable or "quotes" in unavailable:
            return incomplete_sources(output, unavailable, errors)

        prepare = root / "股票池"
        output["phase"] = "roster"
        if prepare.exists():
            prepared = existing_stage(prepare)
        else:
            prepared = execute(month, eligibility, quotes, None, prepare, None, RAW / "submissions.zip", None, trial)
        roster_sources = prepared["sources"]
        if any(roster_sources.get(name) != output["sources"][name] for name in ("eligibility", "quotes")):
            raise ValueError("Roster sources no longer match the verified eligibility and quote receipts")
        if "fiscal" in roster_sources and "fiscal" not in unavailable and roster_sources["fiscal"] != output["sources"]["fiscal"]:
            raise ValueError("Roster used different verified fiscal evidence")
        if prepared["status"] != "REVIEWED_FISCAL_PANEL_REQUIRED":
            return {**output, "status": prepared["status"], "board_input": prepared}
        roster = prepare / "行情排名待核财务.csv"
        if sha(roster) != prepared["pending_roster_sha256"]:
            raise ValueError("Prepared roster changed")

        output["phase"] = "sec_review"
        sec = root / "SEC财报"
        try:
            verified, ready = checked_stage(
                sec, lambda path: capture_sec(month, roster, path, prior=prior, amendments=amendments),
                lambda path: verify_sec(month, path), "SEC_CAPTURE_IN_WINDOW", cutoff,
                can_finish_from_checkpoint=sec_checkpoint_path(sec).exists(),
            )
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            if is_capacity_error(exc):
                raise
            errors["sec_review"] = str(exc)
            verified, ready = {"status": "SOURCE_NEEDS_ATTENTION", "error": str(exc)}, False
        output["sources"]["sec_review"] = verified
        if not ready:
            return incomplete_sources(output, [*unavailable, "sec_review"], errors)
        raw_sec = json.loads((sec / "原件回执.json").read_text())
        if sha(sec / "原件回执.json") != verified["source_receipt_sha256"] or raw_sec["from_roster_sha256"] != sha(roster):
            raise ValueError("SEC reviewed securities differ from the prepared roster")
        for key, source_file in (("prior_panel_sha256", prior), ("reviewed_amendments_sha256", amendments)):
            if raw_sec.get(key) != (sha(source_file) if source_file is not None else None):
                raise ValueError("Existing SEC review used different reviewed evidence")
        if raw_sec.get("prior_manifest_sha256") != (sha(prior.with_suffix(".json")) if prior is not None else None):
            raise ValueError("Existing SEC review used a different prior manifest")
        if unavailable:
            return incomplete_sources(output, unavailable, errors)

        output["phase"] = "input_panel"
        result = root / "结果"
        if result.exists():
            combined = existing_stage(result)
        else:
            combined = execute(month, eligibility, quotes, fiscal, result, None, sec / "submissions.zip", None,
                               trial, sec_review=sec, generate_board=False)
        if combined["sources"] != output["sources"]:
            raise ValueError("Board source receipts differ from the verified archives")
        if combined["status"] != "INPUT_PANEL_READY":
            return {**output, "status": combined["status"], "board_input": combined}
        panel = result / "已绑定月度输入.csv"
        _, manifest = read_panel(panel, month, require_fiscal_evidence=True)
        if manifest["source_receipts"] != output["sources"]:
            raise ValueError("Board panel is not bound to these source receipts")
        if prospective_schedule is not None:
            output["phase"] = "prospective_seal"
            output["prospective_seal"] = seal(month, result, prospective_schedule,
                                               expected_schedule_sha256=prospective_schedule_sha256)
        output["phase"] = "board"
        run(month, result / "榜单", dataset=panel, trial=trial, method_review=method_review)
        board = json.loads((result / "榜单" / "状态.json").read_text())
        if prospective_schedule is not None and output["prospective_seal"]["status"] != "SEALED_INPUTS_READY":
            return {**output, "phase": "prospective_seal", "status": output["prospective_seal"]["status"], "board": board}
        return {**output, "status": board["status"], "board": board}
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        status = "EXTERNAL_STORAGE_FULL" if is_capacity_error(exc) else "STAGE_NEEDS_ATTENTION"
        return {**output, "status": status, "error": str(exc)}


def workflow(month, root, *, prior=None, amendments=None, trial=False, prospective_schedule=None, method_review=None):
    require_external_output(OUT, root)
    try:
        plan = capture_plan(month)
    except CalendarWindowUnavailable as exc:
        return {"month": month, "status": "CALENDAR_WINDOW_UNAVAILABLE", "reason": str(exc), "outcomes_read": False}
    schedule_digest = None
    if prospective_schedule is not None:
        try:
            require_external_output(OUT, prospective_schedule)
            schedule_digest = sha(prospective_schedule)
            schedule = load_schedule(prospective_schedule, expected_sha256=schedule_digest)
            window = schedule["specification"]["windows"].get(month)
            if window is None:
                return {"month": month, "status": "OUTSIDE_REGISTERED_SAMPLE", "phase": "prospective_schedule",
                        "outcomes_read": False}
            if (window["signal_date"] != plan["month_end"]
                    or datetime.fromisoformat(window["signal_close_utc"]) != datetime.fromisoformat(plan["month_end_close_utc"])
                    or datetime.fromisoformat(window["decision_utc"]) != datetime.fromisoformat(plan["decision_cutoff_utc"])):
                raise ValueError("Monthly capture dates differ from the registered sample window")
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
            if is_capacity_error(exc):
                raise
            return {"month": month, "status": "STAGE_NEEDS_ATTENTION", "phase": "prospective_schedule",
                    "error": str(exc), "outcomes_read": False}
    close = datetime.fromisoformat(plan["month_end_close_utc"])
    if now() < close:
        return {"month": month, "status": "MONTH_END_NOT_CLOSED", "month_end_close_utc": close.isoformat(),
                "outcomes_read": False}
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    with external_output_lock(root / ".workflow.lock"):
        require_external_output(OUT, root)
        path = root / "流程输入.json"
        try:
            contract = intent(month, plan, prior, amendments, trial, prospective_schedule, method_review)
            if path.is_symlink():
                raise ValueError("Workflow input contract must be stored in its own run directory")
            existing = path.exists()
            if existing and json.loads(path.read_text(encoding="utf-8")) != contract:
                raise ValueError("Existing workflow directory uses different inputs or trial mode")
        except (OSError, ValueError) as exc:
            if is_capacity_error(exc):
                raise
            return {"month": month, "status": "STAGE_NEEDS_ATTENTION", "phase": "workflow_inputs",
                    "error": str(exc), "outcomes_read": False}
        if prospective_schedule is not None and contract["inputs"]["prospective_schedule"]["sha256"] != schedule_digest:
            return {"month": month, "status": "STAGE_NEEDS_ATTENTION", "phase": "prospective_schedule",
                    "error": "Registered sample schedule changed before starting collection", "outcomes_read": False}
        if not existing:
            with TemporaryDirectory(dir=root, prefix=".monthly-intent-") as temporary:
                staged = Path(temporary) / path.name
                write_json(staged, contract)
                require_external_output(OUT, root, staged)
                staged.replace(path)
        result = resume(month, root, plan, prior, amendments, trial, prospective_schedule, method_review,
                        prospective_schedule_sha256=schedule_digest)
        if result["status"] != "EXTERNAL_STORAGE_FULL":
            try:
                persist_state(root, result)
            except OSError as exc:
                if not is_capacity_error(exc):
                    raise
                return {**result, "status": "EXTERNAL_STORAGE_FULL", "phase": "workflow_state",
                        "error": str(exc)}
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--prior-reviewed", type=Path)
    parser.add_argument("--reviewed-amendments", type=Path)
    parser.add_argument("--prospective-schedule", type=Path)
    parser.add_argument("--method-review", type=Path, nargs=4,
                        metavar=("SCHEDULE", "MONTHLY_ROOT", "OUTCOME_ROOT", "EVALUATION"))
    parser.add_argument("--trial", action="store_true")
    args = parser.parse_args()
    try:
        result = workflow(args.month, args.output, prior=args.prior_reviewed,
                          amendments=args.reviewed_amendments, trial=args.trial,
                          prospective_schedule=args.prospective_schedule, method_review=args.method_review)
    except OSError as exc:
        if not is_capacity_error(exc):
            raise
        result = {"month": args.month, "status": "EXTERNAL_STORAGE_FULL", "phase": "startup",
                  "error": str(exc), "outcomes_read": False}
    print(json.dumps(result, ensure_ascii=False))
    return 2 if result["status"] in {"STAGE_NEEDS_ATTENTION", "CALENDAR_WINDOW_UNAVAILABLE",
                                    "EXTERNAL_STORAGE_FULL"} else 0


if __name__ == "__main__":
    raise SystemExit(main())
