"""Generate a local monthly candidate board using the frozen MVP trial rule."""

import argparse
from collections import Counter
import csv
from datetime import date, datetime, timezone
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

from history import HERE, PROJECT, sha, write_csv
sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import calculation_environment, external_output_lock, require_external_output
from research import OUT, POLICY, RULE_FILE, best_available, load_rule, numeric, ranks, top_ids, write_json

FIELDS = [
    "month", "month_end", "cutoff_utc", "security_id", "historical_ticker", "eligible", "momentum",
    "gp_at", "gp_report_periods", "gp_clock_status", "score", "rank", "rank_limit", "minimum_score",
    "selected", "reason", "ranking_variant", "rule_version", "board_status",
]


def input_clocks(rows, month):
    if not rows:
        return None, None
    as_of = {r["month_end"] for r in rows}
    cutoff = {r["cutoff_utc"] for r in rows}
    if len(as_of) != 1 or len(cutoff) != 1 or {r["month"] for r in rows} != {month}:
        raise ValueError("Mixed signal dates, months or clocks")
    day = next(iter(as_of))
    month_end = date.fromisoformat(day)
    decision = datetime.fromisoformat(next(iter(cutoff)))
    if month_end.isoformat() != day or day[:7] != month or decision.utcoffset() is None or decision.date() < month_end:
        raise ValueError("Invalid month-end or decision cutoff")
    for row in rows:
        observed = row.get("eligibility_model_utc")
        if not observed:
            raise ValueError("Missing eligibility clock")
        eligible_at = datetime.fromisoformat(observed)
        if eligible_at.utcoffset() is None or eligible_at > decision:
            raise ValueError("Invalid eligibility clock")
    return day, decision


def grade(rows, month, rule, *, expected, trial, fiscal_versions=None):
    if not rows:
        return [], "DATA_INSUFFICIENT", "MONTH_ARCHIVE_NOT_AVAILABLE"
    day, now = input_clocks(rows, month)
    if expected <= 0 or len({r["security_id"] for r in rows}) != len(rows):
        raise ValueError("Invalid expected universe or duplicate security")
    if any(r["eligible"] != "True" or not r["security_id"] or not r["historical_ticker"] for r in rows):
        raise ValueError("Input must be the dated eligible roster")
    ranking = ranks(rows, rule["variant"], trial=trial, fiscal_versions=fiscal_versions)
    numbered = {sid: (i, score) for i, (sid, score) in enumerate(ranking, 1)}
    sufficient = len(rows) == expected and len(ranking) / expected >= POLICY["minimum_scoreable_fraction"]
    picked = top_ids(ranking) if sufficient else set()
    if not sufficient:
        status, detail = "DATA_INSUFFICIENT", "ROSTER_OR_POINT_IN_TIME_FACTOR_COVERAGE_INCOMPLETE"
    elif not picked:
        status, detail = "NO_CANDIDATES", "NO_SCORE_AND_RANK_MEETS_RULE"
    elif trial:
        status, detail = "TRIAL_BOARD", "ARCHIVE_TIMING_AND_METHOD_PENDING"
    else:
        status, detail = "CANDIDATES", "RULE_AND_INPUTS_ACCEPTED"
    positions = [sid for sid, _ in ranking] + sorted(r["security_id"] for r in rows if r["security_id"] not in numbered)
    source = {r["security_id"]: r for r in rows}
    result = []
    for sid in positions:
        row = source[sid]
        rank, score = numbered.get(sid, (None, None))
        selected = sid in picked
        fiscal = best_available([row, *(fiscal_versions or {}).get(sid, [])], now, trial)
        if selected:
            reason = "INCLUDED"
        elif numeric(row, "momentum") is None:
            reason = "MISSING_MOMENTUM"
        elif row.get("momentum_input_archive_utc") and datetime.fromisoformat(row["momentum_input_archive_utc"]) > now:
            reason = "MOMENTUM_AFTER_CUTOFF"
        elif fiscal is None:
            reason = "MISSING_FISCAL"
        elif not sufficient:
            reason = "INSUFFICIENT_BATCH_COVERAGE"
        elif score < 2 / 3:
            reason = "BELOW_SCORE_THRESHOLD"
        else:
            reason = "BELOW_RANK_LIMIT"
        result.append({
            "month": month, "month_end": day, "cutoff_utc": now.isoformat(), "security_id": sid,
            "historical_ticker": row["historical_ticker"], "eligible": True, "momentum": row["momentum"],
            "gp_at": fiscal["gp_at_archive"] if fiscal else None,
            "gp_report_periods": fiscal["gp_report_periods"] if fiscal else None,
            "gp_clock_status": fiscal["gp_clock_status"] if fiscal else None, "score": score,
            "rank": rank, "rank_limit": len(ranking) // 3, "minimum_score": 2 / 3,
            "selected": int(selected), "reason": reason, "ranking_variant": rule["variant"],
            "rule_version": rule["version"], "board_status": status,
        })
    return result, status, detail


def verified_method(review, rows):
    from prospective_evaluation import evaluate
    from prospective_holdout import load_schedule

    schedule, monthly_root, outcome_root, evaluation = review
    opening = load_schedule(schedule)["specification"]["first_outcome_opening_utc"]
    if any(datetime.fromisoformat(row["cutoff_utc"]) <= datetime.fromisoformat(opening) for row in rows):
        return None
    result = evaluate(schedule, monthly_root, outcome_root, evaluation, verify=True)
    if (result["status"] != "MET_FROZEN_THRESHOLDS"
            or result.get("archive_verification") != "REBUILT_AND_MATCHED"
            or result.get("rule_sha256") != sha(RULE_FILE) or result.get("outcomes_read") is not True):
        return None
    return {"schedule_sha256": result["schedule_sha256"], "compared_months": result["compared_months"],
            "monthly_rows_sha256": result["monthly_rows_sha256"], "ranks_sha256": result["ranks_sha256"]}


def verify_current_month(month, dataset, rows, manifest, manifest_digest):
    from monthly_quote_capture import capture_plan
    from prospective_holdout import EXPECTED_SOURCE_STATUS, verify_inputs

    require_external_output(OUT, dataset, dataset.with_suffix(".json"), dataset.with_name("财报接入核验.csv"))
    proofs = manifest.get("source_receipts", {})
    if (dataset.name != "已绑定月度输入.csv" or proofs.keys() != EXPECTED_SOURCE_STATUS.keys()
            or any(proofs[key]["status"] != status or proofs[key]["outcomes_read"] is not False
                   for key, status in EXPECTED_SOURCE_STATUS.items())):
        raise ValueError("Formal monthly ranking requires the four verified same-month source archives")
    plan = capture_plan(month)
    decision = datetime.fromisoformat(plan["decision_cutoff_utc"])
    if datetime.now(timezone.utc) < decision or any(
        r["month_end"] != plan["month_end"] or datetime.fromisoformat(r["cutoff_utc"]) != decision for r in rows
    ):
        raise ValueError("This month's decision cutoff has not passed or differs from the verified trading calendar")
    hashes = verify_inputs(month, dataset.parent, proofs, decision)
    if hashes != {"input_sha256": manifest["history_csv_sha256"], "input_manifest_sha256": manifest_digest}:
        raise ValueError("The monthly inputs read for ranking differ from the replayed source archives")


def run(month, output, *, dataset=None, trial=False, method_review=None):
    require_external_output(OUT, output)
    if not re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])", month):
        raise ValueError("Month must be YYYY-MM")
    rule = load_rule(require_frozen=True)
    months_bound = PLAN_MONTHS
    if dataset is None and months_bound[0] <= month <= months_bound[1]:
        dataset = OUT / f"features-{month}.csv"
        with external_output_lock(OUT / ".features.lock"):
            environment = calculation_environment(dataset, output)
            subprocess.run([sys.executable, "-B", str(HERE / "history.py"), "features", "--month", month],
                           check=True, env=environment)
            rows, manifest, manifest_digest = read_board_input(dataset, month)
    elif dataset is None:
        rows, manifest, manifest_digest = [], {}, None
    else:
        rows, manifest, manifest_digest = read_board_input(dataset, month)
    month_end, decision_cutoff = input_clocks(rows, month)
    method = verified_method(method_review, rows) if rows and not trial and method_review else None
    if method is not None:
        verify_current_month(month, dataset, rows, manifest, manifest_digest)
    if rows and not trial and method is None:
        board, status, detail = [], "METHOD_UNVALIDATED", "HOLDOUT_METHOD_OR_CLOCK_EVIDENCE_INSUFFICIENT"
    else:
        board, status, detail = grade(rows, month, rule, expected=400, trial=trial)
    output = output.resolve()
    require_external_output(OUT, output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".monthly-", dir=output.parent) as temporary:
        stage = Path(temporary) / "result"
        stage.mkdir()
        full, candidates = stage / "全榜.csv", stage / "候选.csv"
        write_csv(full, board, FIELDS)
        write_csv(candidates, [r for r in board if r["selected"]], FIELDS)
        receipt = {
            "month": month, "status": status, "reason": detail, "trial_requested": trial,
            "month_end": month_end, "decision_cutoff_utc": decision_cutoff.isoformat() if decision_cutoff else None,
            "input_roster_count": len(rows), "scoreable": sum(r["rank"] is not None for r in board),
            "candidates": sum(r["selected"] for r in board),
            "row_reasons": dict(Counter(r["reason"] for r in board)),
            "rule_sha256": sha(RULE_FILE), "rule_version": rule["version"],
            "price_snapshot": manifest.get("price_snapshot"), "input": str(dataset) if dataset else None,
            "input_sha256": manifest.get("history_csv_sha256"), "input_manifest_sha256": manifest_digest,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "full_sha256": sha(full), "candidate_sha256": sha(candidates),
        }
        if method is not None:
            receipt["verified_method_review"] = method
        write_json(stage / "状态.json", receipt)
        require_external_output(OUT, output, stage)
        try:
            stage.rename(output)
        except OSError:
            saved_full, saved_candidates, saved_receipt = (
                output / name for name in ("全榜.csv", "候选.csv", "状态.json")
            )
            require_external_output(output, saved_full, saved_candidates, saved_receipt)
            if not saved_receipt.is_file():
                raise
            prior = json.loads(saved_receipt.read_text())
            comparable = receipt.keys() - {"generated_at_utc", "input"}
            # Older receipts did not include all provenance fields.
            comparable -= {"input_manifest_sha256", "month_end", "decision_cutoff_utc"} - prior.keys()
            for key in comparable:
                if receipt[key] != prior[key]:
                    raise ValueError("Output directory already contains a different monthly result")
            if sha(saved_full) != receipt["full_sha256"] or sha(saved_candidates) != receipt["candidate_sha256"]:
                raise ValueError("Existing result does not match its manifest")
            receipt = prior
    print(json.dumps(receipt, ensure_ascii=False))


def read_board_input(dataset, month, *, require_fiscal_evidence=False):
    manifest_bytes = dataset.with_suffix(".json").read_bytes()
    manifest = json.loads(manifest_bytes)
    rows = panel_rows(dataset, month, manifest, require_fiscal_evidence=require_fiscal_evidence)
    return rows, manifest, sha256(manifest_bytes).hexdigest()


def read_panel(dataset, month, *, require_fiscal_evidence=False):
    rows, manifest, _ = read_board_input(dataset, month, require_fiscal_evidence=require_fiscal_evidence)
    return rows, manifest


def panel_rows(dataset, month, manifest, *, require_fiscal_evidence=False):
    raw = dataset.read_bytes()
    if (manifest["history_csv_sha256"] != sha256(raw).hexdigest()
            or manifest["sample_plan_sha256"] != sha(HERE / "样本划分.json")):
        raise ValueError("Input manifest does not match historical data and sample contract")
    if require_fiscal_evidence or "fiscal_evidence_sha256" in manifest:
        evidence = dataset.with_name("财报接入核验.csv")
        if not evidence.is_file() or sha(evidence) != manifest.get("fiscal_evidence_sha256"):
            raise ValueError("Fiscal evidence is missing or does not match the input manifest")
    rows = [r for r in csv.DictReader(StringIO(raw.decode("utf-8-sig"), newline="")) if r["month"] == month]
    expected = manifest.get("months", {}).get(month, {}).get("席位", 0)
    if len(rows) != expected:
        raise ValueError("Manifest roster count and input rows differ")
    return rows


PLAN_MONTHS = ("2021-01", "2025-12")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--input", type=Path, help="Panel with a matching source manifest")
    parser.add_argument("--trial", action="store_true", help="Explicitly allow the archival diagnostic board")
    parser.add_argument("--method-review", type=Path, nargs=4,
                        metavar=("SCHEDULE", "MONTHLY_ROOT", "OUTCOME_ROOT", "EVALUATION"))
    args = parser.parse_args()
    run(args.month, args.output, dataset=args.input, trial=args.trial, method_review=args.method_review)
