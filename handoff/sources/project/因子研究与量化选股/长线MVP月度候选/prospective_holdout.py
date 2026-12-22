"""Pre-register the next independent sample and bind each month's inputs before its entry."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from fsds_coverage import OUT, require_external_output
from history import HERE, PLAN, sha
from monthly import read_board_input
from monthly_capture_board import execute
from monthly_fiscal_capture import scheduled_refresh
from monthly_quote_capture import capture_calendar, capture_plan, month_end_quote_release, now
from research import POLICY, RULE_FILE, load_rule, ranks, top_ids, write_json

SAMPLE_MONTHS = ("2026-12", *(f"2027-{i:02d}" for i in range(1, 12)))
EXPECTED_SOURCE_STATUS = {
    "eligibility": "MONTH_END_SOURCE_OBSERVED", "quotes": "RECEIVED_BY_DECISION_CUTOFF",
    "fiscal": "RECEIVED_BY_DECISION_CUTOFF", "sec_review": "SEC_CAPTURE_IN_WINDOW",
}


def cohort_identity(scoreable, candidates):
    return {
        "scoreable": len(scoreable), "candidate_count": len(candidates),
        "scoreable_ids_sha256": sha256("\n".join(sorted(scoreable)).encode()).hexdigest(),
        "candidate_ids_sha256": sha256("\n".join(sorted(candidates)).encode()).hexdigest(),
    }


def specification():
    rule = load_rule(require_frozen=True)
    calendar, _ = capture_calendar()
    days = sorted(calendar)
    windows = {}
    for month in SAMPLE_MONTHS:
        plan = capture_plan(month)
        decision = datetime.fromisoformat(plan["decision_cutoff_utc"])
        entry = next(i for i, day in enumerate(days) if calendar[day][0] > decision)
        exit_ = entry + PLAN["observation_sessions"]
        windows[month] = {
            "signal_date": plan["month_end"], "signal_close_utc": plan["month_end_close_utc"],
            "decision_utc": decision.isoformat(), "entry_utc": calendar[days[entry]][0].isoformat(),
            "exit_utc": calendar[days[exit_]][0].isoformat(),
        }
    return {
        "rule_sha256": sha(RULE_FILE), "original_sample_contract_sha256": sha(HERE / "样本划分.json"),
        "comparison_sha256": sha(HERE / "比较口径.json"), "variant": rule["variant"],
        "thresholds": rule["holdout_thresholds"], "minimum_scoreable_fraction": POLICY["minimum_scoreable_fraction"],
        "minimum_observed_fraction": POLICY["minimum_observed_fraction_group_and_baseline"],
        "windows": windows, "first_outcome_opening_utc": windows[SAMPLE_MONTHS[-1]]["exit_utc"],
        "outcomes_read": False,
    }


def publish_once(path, value, deadline):
    require_external_output(OUT, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent, prefix=".holdout-seal-") as temp:
        stage = Path(temp) / path.name
        write_json(stage, value)
        require_external_output(OUT, path)
        if now() >= deadline:
            return False
        os.link(stage, path)
        return True


def load_schedule(path, *, expected_sha256=None):
    require_external_output(OUT, path)
    raw = path.read_bytes()
    if expected_sha256 is not None and sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Registered sample schedule differs from the workflow input")
    record = json.loads(raw)
    spec = specification()
    registered = datetime.fromisoformat(record["registered_utc"])
    if (record["specification"] != spec or registered.tzinfo is None
            or registered >= datetime.fromisoformat(spec["windows"][SAMPLE_MONTHS[0]]["signal_close_utc"])):
        raise ValueError("Prospective schedule differs or was registered after the first signal")
    return record


def verify_inputs(month, board_dir, proofs, sealed_at):
    root = board_dir.parent
    eligibility, quotes, fiscal, sec = (root / name for name in ("资格", "行情", "财报", "SEC财报"))
    for directory, key, entries in ((eligibility, "eligibility", "files"), (quotes, "quotes", "quote_pages")):
        path = directory / "RECEIPT.json"
        require_external_output(OUT, path)
        raw = path.read_bytes()
        receipt = json.loads(raw)
        if (sha256(raw).hexdigest() != proofs[key]["receipt_sha256"] or
                any(datetime.fromisoformat(p["received_at_utc"]) > sealed_at for p in receipt[entries])):
            raise ValueError("A quote or eligibility receipt was unavailable when the seal was written")
    require_external_output(OUT, root)
    with TemporaryDirectory(dir=root, prefix=".prospective-input-replay-") as temporary:
        replay = Path(temporary) / "重建输入"
        checked = execute(month, eligibility, quotes, fiscal, replay, None, sec / "submissions.zip",
                          None, False, sec_review=sec, generate_board=False)
        if checked["status"] != "INPUT_PANEL_READY" or checked["sources"] != proofs:
            raise ValueError("Prospective inputs no longer match their verified source archives")
        name = "已绑定月度输入.csv"
        original, rebuilt = board_dir / name, replay / name
        table_digest, manifest_digest = sha(rebuilt), sha(rebuilt.with_suffix(".json"))
        if sha(original) != table_digest or sha(original.with_suffix(".json")) != manifest_digest:
            raise ValueError("Monthly inputs differ from the panel rebuilt from verified source archives")
        return {"input_sha256": table_digest, "input_manifest_sha256": manifest_digest}


def register(path):
    require_external_output(OUT, path)
    if path.exists():
        return load_schedule(path)
    spec = specification()
    current = now()
    first_signal = datetime.fromisoformat(spec["windows"][SAMPLE_MONTHS[0]]["signal_close_utc"])
    if current >= first_signal:
        raise ValueError("Registration must precede the first signal in the fixed prospective sample")
    try:
        if not publish_once(path, {"specification": spec, "registered_utc": current.isoformat()}, first_signal):
            raise ValueError("Registration must precede the first signal in the fixed prospective sample")
    except FileExistsError:
        pass
    return load_schedule(path)


def sealed_input(month, board_dir, schedule, sealed_at):
    spec = schedule["specification"]
    window = spec["windows"][month]
    decision = datetime.fromisoformat(window["decision_utc"])
    entry = datetime.fromisoformat(window["entry_utc"])
    if not decision <= sealed_at < entry:
        raise ValueError("Monthly inputs must be sealed between the decision and the first outcome open")
    path = board_dir / "已绑定月度输入.csv"
    rows, manifest, manifest_digest = read_board_input(path, month, require_fiscal_evidence=True)
    proofs = manifest["source_receipts"]
    if set(proofs) != set(EXPECTED_SOURCE_STATUS) or any(
        proofs[k]["status"] != status or proofs[k]["outcomes_read"] is not False
        for k, status in EXPECTED_SOURCE_STATUS.items()
    ):
        raise ValueError("Monthly prospective seal requires all four timely source receipts")
    for source in ("quotes", "fiscal"):
        if proofs[source]["month"] != month or datetime.fromisoformat(proofs[source]["decision_cutoff_utc"]) != decision:
            raise ValueError("Source receipt belongs to another monthly decision")
    if (proofs["eligibility"]["directory_created_at"][:10] != window["signal_date"]
            or set(proofs["sec_review"]["months"]) != {month}
            or proofs["sec_review"]["frozen_rule_sha256"] != spec["rule_sha256"]
            or any(datetime.fromisoformat(proofs[source]["last_received_at_utc"]) > min(decision, sealed_at)
                   for source in ("fiscal", "sec_review"))):
        raise ValueError("Eligibility or SEC receipt month, rule or actual time differs")
    input_hashes = verify_inputs(month, board_dir, proofs, sealed_at)
    if (input_hashes["input_sha256"] != manifest["history_csv_sha256"]
            or input_hashes["input_manifest_sha256"] != manifest_digest):
        raise ValueError("Monthly input or its manifest changed during prospective verification")
    if len(rows) != 400 or len({r["security_id"] for r in rows}) != 400 or any(
        not r["security_id"] or r["eligible"] != "True" or r["month_end"] != window["signal_date"]
        or datetime.fromisoformat(r["cutoff_utc"]) != decision
        or datetime.fromisoformat(r["eligibility_model_utc"]) > min(decision, sealed_at)
        or (r["gp_at_archive"] and (r["gp_clock_status"] != "VERIFIED_ARCHIVE" or
                                    not r["gp_actual_available_utc"] or
                                    datetime.fromisoformat(r["gp_actual_available_utc"]) > min(decision, sealed_at)))
        for r in rows
    ):
        raise ValueError("Monthly roster or financial feature clocks do not match the registered plan")
    scored = ranks(rows, spec["variant"], trial=False)
    selected = top_ids(scored) if len(scored) / len(rows) >= spec["minimum_scoreable_fraction"] else set()
    return {
        "month": month, "window": window, "sealed_at_utc": sealed_at.isoformat(), "rule_sha256": spec["rule_sha256"],
        **input_hashes,
        "pool_count": len(rows), **cohort_identity([sid for sid, _ in scored], selected),
        "status": "SEALED_INPUTS_READY" if selected else "SEALED_INPUTS_INSUFFICIENT", "outcomes_read": False,
    }


def verify_existing_seal(month, board_dir, schedule, schedule_digest, current):
    path = board_dir / "独立复查输入封存.json"
    require_external_output(OUT, board_dir, path)
    previous = json.loads(path.read_text())
    sealed_at = datetime.fromisoformat(previous["sealed_at_utc"])
    if sealed_at > current:
        raise ValueError("Existing monthly seal has a future timestamp")
    expected = sealed_input(month, board_dir, schedule, sealed_at)
    if {**expected, "schedule_sha256": schedule_digest} != previous:
        raise ValueError("Sealed monthly inputs or schedule changed")
    return previous


def seal(month, board_dir, schedule_path, *, expected_schedule_sha256=None):
    require_external_output(OUT, board_dir, schedule_path)
    schedule_digest = expected_schedule_sha256 or sha(schedule_path)
    schedule = load_schedule(schedule_path, expected_sha256=schedule_digest)
    if month not in schedule["specification"]["windows"]:
        return {"month": month, "status": "OUTSIDE_REGISTERED_SAMPLE", "outcomes_read": False}
    path = board_dir / "独立复查输入封存.json"
    if path.exists() or path.is_symlink():
        return verify_existing_seal(month, board_dir, schedule, schedule_digest, now())
    current = now()
    window = schedule["specification"]["windows"][month]
    entry = datetime.fromisoformat(window["entry_utc"])
    if current < datetime.fromisoformat(window["decision_utc"]):
        return {"month": month, "status": "AWAITING_DECISION", "outcomes_read": False}
    missed = {"month": month, "status": "MISSED_SEALING_WINDOW", "outcomes_read": False}
    if current >= entry:
        return missed
    value = {**sealed_input(month, board_dir, schedule, current), "schedule_sha256": schedule_digest}
    verified_at = now()
    if verified_at >= entry:
        return missed
    if verified_at < current:
        raise ValueError("System clock moved backward during monthly seal verification")
    value["sealed_at_utc"] = verified_at.isoformat()
    try:
        if not publish_once(path, value, entry):
            return missed
    except FileExistsError:
        return seal(month, board_dir, schedule_path, expected_schedule_sha256=schedule_digest)
    return value


def source_windows(window, current):
    plan = {"month_end": window["signal_date"], "decision_cutoff_utc": window["decision_utc"]}
    cutoff = datetime.fromisoformat(window["decision_utc"])
    close = datetime.fromisoformat(window["signal_close_utc"])
    quote_release = month_end_quote_release(plan)

    def timing(first):
        return {
            "earliest_attempt_utc": first.isoformat(),
            "receipt_cutoff_utc": cutoff.isoformat(),
            "time_status": "WINDOW_CLOSED" if current > cutoff else "WINDOW_NOT_OPEN" if current < first else "IN_WINDOW",
        }

    return {
        "eligibility": {**timing(close), "required_directory_date": window["signal_date"]},
        "quotes": {**timing(close), "month_end_session": timing(quote_release)},
        "fiscal": timing(scheduled_refresh(plan)),
        "sec_review": {**timing(quote_release), "requires": ["verified_eligibility", "verified_quotes"]},
    }


def sample_status(schedule_path, monthly_root):
    """Report capture and seal windows without opening outcomes or creating a seal."""
    require_external_output(OUT, schedule_path, monthly_root)
    digest = sha(schedule_path)
    schedule = load_schedule(schedule_path, expected_sha256=digest)
    spec = schedule["specification"]
    current = now()
    months = {}
    for month, window in spec["windows"].items():
        timing = {"window": window, "source_windows": source_windows(window, current)}
        board = monthly_root / f"{month}-月末归档" / "结果"
        path = board / "独立复查输入封存.json"
        if path.exists() or path.is_symlink():
            try:
                checked = verify_existing_seal(month, board, schedule, digest, current)
                months[month] = {"status": checked["status"], **timing,
                                 "scoreable": checked["scoreable"], "candidate_count": checked["candidate_count"]}
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                require_external_output(OUT, monthly_root)
                months[month] = {"status": "SEAL_VERIFICATION_FAILED", **timing, "reason": str(exc)}
            continue
        if current < datetime.fromisoformat(window["signal_close_utc"]):
            state = "AWAITING_MONTH_END"
        elif current < datetime.fromisoformat(window["decision_utc"]):
            state = "INPUT_CAPTURE_WINDOW"
        elif current < datetime.fromisoformat(window["entry_utc"]):
            state = "INPUT_SEAL_WINDOW"
        else:
            state = "MISSED_SEALING_WINDOW"
        months[month] = {"status": state, **timing}
    states = [m["status"] for m in months.values()]
    sealed = states.count("SEALED_INPUTS_READY")
    possible = sum(s not in {"SEALED_INPUTS_INSUFFICIENT", "MISSED_SEALING_WINDOW", "SEAL_VERIFICATION_FAILED"}
                   for s in states)
    minimum = spec["thresholds"]["minimum_months"]
    return {"checked_at_utc": current.isoformat(), "verified_sealed_months": sealed,
            "maximum_possible_sealed_months": possible, "minimum_months": minimum,
            "enough_months_still_possible": possible >= minimum,
            "earliest_outcome_review_utc": spec["first_outcome_opening_utc"],
            "months": months, "outcomes_read": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schedule", required=True, type=Path)
    parser.add_argument("--month")
    parser.add_argument("--board-directory", type=Path)
    parser.add_argument("--monthly-root", type=Path, help="Read only the registered schedule and monthly seal status")
    args = parser.parse_args()
    if bool(args.month) != bool(args.board_directory):
        parser.error("Use --month and --board-directory together, or register only")
    if args.monthly_root is not None:
        if args.month:
            parser.error("--monthly-root is read-only and cannot be used with --month")
        result = sample_status(args.schedule, args.monthly_root)
    else:
        result = seal(args.month, args.board_directory, args.schedule) if args.month else register(args.schedule)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
