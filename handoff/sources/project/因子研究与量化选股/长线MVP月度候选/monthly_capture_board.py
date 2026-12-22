"""Build a monthly board from verified, same-month source receipts."""

import argparse
from collections import Counter
import csv
from datetime import date, datetime
from fractions import Fraction
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from fsds_coverage import OUT, RAW, require_external_output
from history import HERE, sha, write_csv
from independent_inputs import cohort, core
from latest_month_inputs import month_windows
from monthly import read_panel, run
from monthly_eligibility_capture import read_verified as read_eligibility, verify as verify_eligibility
from monthly_fiscal_capture import bind, read_capture
from monthly_quote_capture import capture_calendar, load_captured_market, verify as verify_quotes
from monthly_sec_review import verify as verify_sec
from research import write_json


LIQUIDITY_GAP_FILE = "流动性资格缺口.csv"
LIQUIDITY_GAP_FIELDS = ("ticker", "security_id", "eligibility", "reason", "valid_sessions",
                        "median_dollar_volume", "at_or_above_boundary", "unusable_sessions")


def sources(month, eligibility, quotes, fiscal):
    results, reasons = {}, []
    checks = (
        ("eligibility", lambda: verify_eligibility(eligibility), "MONTH_END_SOURCE_OBSERVED"),
        ("quotes", lambda: verify_quotes(month, quotes), "RECEIVED_BY_DECISION_CUTOFF"),
    )
    if fiscal is not None:
        checks += (("fiscal", lambda: read_capture(month, fiscal)[1], "RECEIVED_BY_DECISION_CUTOFF"),)
    for name, check, expected in checks:
        try:
            result = check()
        except (OSError, ValueError, RuntimeError, KeyError) as exc:
            results[name] = {"status": "SOURCE_UNVERIFIED", "error": str(exc)}
            reasons.append(name)
            continue
        results[name] = result
        if result["status"] != expected or (name == "eligibility" and
                                           result["directory_created_at"][:7] != month):
            reasons.append(name)
    return results, reasons


def price_roster(month, eligibility, quotes, source_proof):
    observed, proof = read_eligibility(eligibility)
    if proof != source_proof["eligibility"]:
        raise ValueError("Eligibility evidence changed during the read")
    calendar, _ = capture_calendar()
    _, windows = month_windows(calendar, [month])
    window = windows[month]
    members, projection, by_id = [], {}, {}
    for row in observed:
        decision, ticker = row["decision"], row["symbol"]
        if decision == "ELIGIBLE_OBSERVED":
            pid = int(row["security_id"].removeprefix("SHARADAR:"))
            members.append({"permaticker": pid, "security_id": row["security_id"], "ticker_canonical": ticker,
                            "life_start_date": row["vendor_first_price_date"],
                            "venue_evidence_basis": "NASDAQ_DIRECTORY_AND_SHARADAR_SECURITY_MASTER"})
        elif decision.startswith("UNKNOWN_"):
            # Negative keys keep unresolved symbols distinct from permanent vendor IDs.
            pid = -(len(by_id) + 1)
        else:
            continue
        projection[pid] = ticker
        by_id[pid] = row
    market, quote_proof = load_captured_market(month, quotes, projection, projection=projection)
    if source_proof["quotes"] != quote_proof:
        raise ValueError("Quote evidence changed during the read")
    roster, count = cohort(members, window, market)
    floor = roster[-1]["median_dollar_volume"] if len(roster) == 400 else None
    gaps = liquidity_gaps(by_id, market, window, floor)
    unresolved = [row["ticker"] for row in gaps if row["at_or_above_boundary"]]
    return roster, count, unresolved, gaps


def liquidity_gaps(by_id, market, window, floor):
    """Explain absent liquidity and unresolved eligibility using the same as-of inputs."""
    dates, cutoff = window["liquidity_dates"], window["cutoff"]
    gaps = []
    for pid, row in by_id.items():
        valuations = market.get(pid, {})
        known_eligible = row["decision"] == "ELIGIBLE_OBSERVED"
        liquidity = core.liquidity_rank(valuations, dates, cutoff)
        finite = liquidity.state == core.FINITE
        too_new = known_eligible and date.fromisoformat(row["vendor_first_price_date"]) > dates[0]
        if finite and known_eligible and not too_new:
            continue
        blockers = []
        for day in dates:
            value = core.read_value(valuations.get(day), "dollar_volume", cutoff)
            if value.state != core.FINITE:
                blockers.append(f"{day.isoformat()}:{value.reason}")
        gaps.append({
            "ticker": row["symbol"], "security_id": row["security_id"], "eligibility": row["decision"],
            "reason": ("LISTED_AFTER_WINDOW_START" if too_new else "ELIGIBILITY_UNVERIFIED" if finite
                       else liquidity.reason),
            "valid_sessions": len(dates) - len(blockers),
            "median_dollar_volume": liquidity.raw if finite else None,
            "at_or_above_boundary": not known_eligible and finite and floor is not None and liquidity.raw >= floor,
            "unusable_sessions": "|".join(blockers),
        })
    return gaps


def merge_fiscal(month, roster, reviewed_rows, fiscal_rows, eligibility_clock):
    keys = {r["security_id"] for r in roster}
    reviewed = {r["security_id"]: r for r in reviewed_rows}
    fiscal = {r["security_id"]: r for r in fiscal_rows}
    if len(keys) != 400 or len(reviewed_rows) != 400 or len(fiscal_rows) != 400 or keys != reviewed.keys() or keys != fiscal.keys():
        raise ValueError("Current price roster and reviewed fiscal securities differ")
    panel = []
    for row in roster:
        sid = row["security_id"]
        value, bound = reviewed[sid], fiscal[sid]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        if (value["ticker"] != row["ticker"] or bound["ticker"] != row["ticker"] or bound["month"] != month
                or value["month_end"] != row["month_end"]
                or datetime.fromisoformat(value["cutoff_utc"]) != cutoff):
            raise ValueError(f"Same-month identity or clock differs for {sid}")
        timely = bound["gp_clock_status"] == "VERIFIED_ARCHIVE" and bound["public_match"] == "True"
        if timely and (not bound["gp_actual_available_utc"]
                       or datetime.fromisoformat(bound["gp_actual_available_utc"]) > cutoff):
            raise ValueError(f"Verified fiscal receipt is outside its decision window for {sid}")
        panel.append({
            **row, "month": month, "eligible": True, "historical_ticker": row["ticker"],
            "eligibility_model_utc": eligibility_clock,
            "gp_at_archive": float(Fraction(bound["vendor_ratio"])) if timely else "",
            "gp_actual_available_utc": bound["gp_actual_available_utc"] if timely else "",
            "gp_report_periods": value["gp_report_periods"], "gp_version": bound["sec_accessions"],
            "gp_clock_status": bound["gp_clock_status"], "fiscal_comparison": bound["public_comparison"],
        })
    return panel


def execute(month, eligibility, quotes, fiscal, output, reviewed, submissions, supplement, trial, *,
            sec_review=None, generate_board=True):
    if fiscal is None and (reviewed is not None or sec_review is not None):
        raise ValueError("Board generation requires the fiscal source archive")
    require_external_output(OUT, output)
    if output.exists():
        raise FileExistsError(f"Use a new output directory: {output}")
    proofs, invalid = sources(month, eligibility, quotes, fiscal)
    if sec_review is not None:
        try:
            proofs["sec_review"] = verify_sec(month, sec_review)
        except (OSError, ValueError, RuntimeError, KeyError) as exc:
            proofs["sec_review"] = {"status": "SOURCE_UNVERIFIED", "error": str(exc)}
        if proofs["sec_review"]["status"] != "SEC_CAPTURE_IN_WINDOW":
            invalid.append("sec_review")
        reviewed, submissions = sec_review / "SEC核对表.csv", sec_review / "submissions.zip"
    status = {"month": month, "outcomes_read": False, "sources": proofs}
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".captured-board-") as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        if invalid:
            status.update(status="SOURCE_WINDOW_INCOMPLETE", unavailable=invalid)
        else:
            roster, count, unresolved, gaps = price_roster(month, eligibility, quotes, proofs)
            gap_path = stage / LIQUIDITY_GAP_FILE
            write_csv(gap_path, gaps, columns=LIQUIDITY_GAP_FIELDS)
            status.update(liquidity_gap_rows=len(gaps), liquidity_gap_sha256=sha(gap_path))
            status.update(roster_count=len(roster), liquidity_count=count, unresolved_at_liquidity_boundary=unresolved)
            if len(roster) != 400 or unresolved:
                status["status"] = "ELIGIBILITY_OR_LIQUIDITY_INCOMPLETE"
            elif reviewed is None:
                status["status"] = "REVIEWED_FISCAL_PANEL_REQUIRED"
                pending = stage / "行情排名待核财务.csv"
                write_csv(pending, roster)
                status["pending_roster_sha256"] = sha(pending)
            else:
                rows, _ = read_panel(reviewed, month)
                bound = bind(month, fiscal, reviewed, submissions, supplement, destination=stage)
                if bound["receipt_sha256"] != proofs["fiscal"]["receipt_sha256"]:
                    raise ValueError("Fiscal receipt changed during the read")
                evidence_bytes = (stage / "财报接入核验.csv").read_bytes()
                if sha256(evidence_bytes).hexdigest() != bound["evidence_sha256"]:
                    raise ValueError("Fiscal evidence changed during the read")
                evidence = list(csv.DictReader(StringIO(evidence_bytes.decode("utf-8-sig"), newline="")))
                # Use the latest metadatum's actual receipt time, never the directory creation time alone.
                receipt_bytes = (eligibility / "RECEIPT.json").read_bytes()
                if sha256(receipt_bytes).hexdigest() != proofs["eligibility"]["receipt_sha256"]:
                    raise ValueError("Eligibility receipt changed during the read")
                meta = json.loads(receipt_bytes)
                clock = max(f["received_at_utc"] for f in meta["files"])
                panel = merge_fiscal(month, roster, rows, evidence, clock)
                path = stage / "已绑定月度输入.csv"
                write_csv(path, panel)
                status.update(status="INPUT_PANEL_READY", fiscal_counts=dict(Counter(r["gp_clock_status"] for r in panel)))
                write_json(path.with_suffix(".json"), {
                    "months": {month: {"席位": 400}}, "history_csv_sha256": sha(path),
                    "sample_plan_sha256": sha(HERE / "样本划分.json"),
                    "price_snapshot": proofs["quotes"]["receipt_sha256"],
                    "fiscal_evidence_sha256": bound["evidence_sha256"], "source_receipts": proofs,
                })
        write_json(stage / "接入状态.json", status)
        require_external_output(OUT, output)
        stage.rename(output)
    if generate_board and status["status"] == "INPUT_PANEL_READY":
        run(month, output / "榜单", dataset=output / "已绑定月度输入.csv", trial=trial)
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True)
    for name in ("eligibility", "quotes", "fiscal", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--reviewed-panel", type=Path)
    parser.add_argument("--sec-review", type=Path, help="Verified public SEC review directory")
    parser.add_argument("--submissions", type=Path, default=RAW / "submissions.zip")
    parser.add_argument("--sec-supplement", type=Path)
    parser.add_argument("--trial", action="store_true")
    args = parser.parse_args()
    if args.sec_review is not None and args.reviewed_panel is not None:
        parser.error("Use one reviewed SEC input")
    result = execute(args.month, args.eligibility, args.quotes, args.fiscal, args.output,
                     args.reviewed_panel, args.submissions, args.sec_supplement, args.trial,
                     sec_review=args.sec_review)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
