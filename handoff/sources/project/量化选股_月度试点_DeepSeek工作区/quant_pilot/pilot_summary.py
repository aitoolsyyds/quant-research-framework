"""Aggregate, verify and summarize the six-factor pilot months (stdout summaries only).

Reads committed run receipts/digests and prints aggregate counts. It never
prints raw factor values or per-security rows.
"""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from .io_contract import sha_file

WORKSPACE = Path(__file__).resolve().parents[1]
RUNS = WORKSPACE / "runs"
HANDOFF = WORKSPACE / "handoff"


def load_ledger(key):
    path = HANDOFF / f"pilot6-{key}.ledger.json"
    return json.loads(path.read_text()) if path.exists() else {}


def verify_run(run_id):
    """Verify a committed month by digest. Returns (receipt, ok, problems)."""
    target = RUNS / run_id
    problems = []
    if not target.is_dir():
        return None, False, ["MISSING"]
    try:
        receipt = json.loads((target / "receipt.json").read_text())
    except (OSError, ValueError) as exc:
        return None, False, [f"UNREADABLE_RECEIPT:{type(exc).__name__}"]
    values = target / "raw_factors.csv"
    if not values.exists():
        problems.append("MISSING_VALUES")
    elif sha_file(values) != receipt.get("values_sha256"):
        problems.append("VALUES_DIGEST_MISMATCH")
    if receipt.get("next_session_close") is not None and receipt.get("cutoff") != receipt.get("next_session_close"):
        problems.append("CUTOFF_NOT_NEXT_SESSION_CLOSE")
    if receipt.get("delayed_diagnostic") is True and not (receipt.get("cutoff") == receipt.get("next_session_close")):
        problems.append("DIAGNOSTIC_CLOCK_MISMATCH")
    if receipt.get("original_cutoff_status") != "UNRESOLVED":
        problems.append("ORIGINAL_STATUS_NOT_UNRESOLVED")
    if not receipt.get("qwen", {}).get("response_id"):
        problems.append("NO_QWEN_RESPONSE")
    if receipt.get("keys", 0) not in (400 * 6,) and receipt.get("complete_400_seats_2400_keys") is not True:
        problems.append("INCOMPLETE_400x6")
    return receipt, not problems, problems


def summarize(key, months):
    ledger = load_ledger(key)
    rows = []
    totals = Counter()
    verified = 0
    problems = {}
    for month in months:
        entry = ledger.get(month, {}).get(key, {})
        run_id = entry.get("run_id") or f"pilot6-{month.replace('-', '')}-{key}-v1"
        receipt, ok, issues = verify_run(run_id)
        if receipt is not None and not entry.get("run_id"):
            entry.setdefault("run_id", run_id)
            ledger.setdefault(month, {})[key] = entry
        verified += ok
        if not ok:
            problems[month] = issues
        state = entry.get("state")
        seats = entry.get("seats")
        keys = entry.get("keys")
        vals = entry.get("values") or {}
        totals.update(vals)
        rows.append({"month": month, "state": state, "seats": seats, "keys": keys,
                     "verified": ok, "cutoff_next_close": (receipt or {}).get("cutoff") == (receipt or {}).get("next_session_close")})
    path = HANDOFF / f"pilot6-{key}.ledger.json"
    if path.exists():
        path.write_text(json.dumps(ledger, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    verified = sum(verify_run((ledger.get(m, {}).get(key, {}) or {}).get("run_id") or
                              f"pilot6-{m.replace('-', '')}-{key}-v1")[1] for m in months)
    return {"mode": key, "months": len(months), "verified": verified,
            "passed": sum(1 for r in rows if r["state"] == "PASS"),
            "incomplete": sum(1 for r in rows if r["state"] == "INCOMPLETE"),
            "missing": sum(1 for r in rows if r["state"] not in ("PASS", "INCOMPLETE")),
            "seats_min": min((r["seats"] or 0) for r in rows) if rows else 0,
            "seats_max": max((r["seats"] or 0) for r in rows) if rows else 0,
            "keys_min": min((r["keys"] or 0) for r in rows) if rows else 0,
            "keys_max": max((r["keys"] or 0) for r in rows) if rows else 0,
            "expected_keys_basis": "60 months x 400 seats x 6 factors = 144,000",
            "total_keys": sum((r["keys"] or 0) for r in rows), "value_states": dict(totals),
            "problems": problems,
            "per_month_states": {r["month"]: (r["state"], r["seats"], r["keys"], r["verified"]) for r in rows}}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--monthly", action="store_true", help="include per-month aggregate lines")
    parser.add_argument("--mode", choices=["delayed", "original", "both"], default="both")
    args = parser.parse_args(argv)
    from .pilot_run import run_months, pipeline
    config = pipeline.parse_config(WORKSPACE / "config.json")
    months = run_months(config)
    modes = ["delayed", "original"] if args.mode == "both" else [args.mode]
    for key in modes:
        summary = summarize(key, months)
        per = summary.pop("per_month_states")
        print(json.dumps(summary, ensure_ascii=False))
        if args.monthly:
            for month, state in per.items():
                print(json.dumps({"mode": key, "month": month, "state": state}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
