"""Check real historical output and guarded edge cases through the same ranking code."""

import argparse
import json
from pathlib import Path

from history import sha
from monthly import grade, require_external_output
from research import OUT, load_rule, read_rows, write_json


def fixture(index, momentum, gp="0.5"):
    return {
        "month": "2024-04", "month_end": "2024-04-30", "cutoff_utc": "2024-05-01T20:00:00+00:00",
        "eligibility_model_utc": "2024-04-30T20:00:00+00:00", "eligible": "True",
        "security_id": f"EXAMPLE:{index}", "historical_ticker": f"T{index}",
        "momentum": momentum, "momentum_input_archive_utc": "2024-04-01T20:00:00+00:00",
        "gp_at_archive": gp, "gp_report_periods": "ARY:2023-12-31", "gp_clock_status": "VERIFIED_ARCHIVE",
        "gp_actual_available_utc": "2024-03-01T20:00:00+00:00",
    }


def main(output=OUT / "程序验收.json"):
    require_external_output(OUT, output)
    rule = load_rule(require_frozen=True)
    answers = read_rows(OUT / "盲核-2024-04-预期.csv")
    actual = read_rows(OUT / "2024-04-盲核/全榜.csv")
    cols = ("security_id", "rank", "selected", "reason")
    assert [{k: r[k] for k in cols} for r in actual] == answers
    duplicated = OUT / "2024-04-盲核-复跑"
    for name in ("全榜.csv", "候选.csv"):
        assert sha(OUT / "2024-04-盲核" / name) == sha(duplicated / name)

    base = [fixture(i+1, m) for i, m in enumerate(("0.90", "0.90", "0.90", "0.90", "0.60", "0.50", "0.40", "0.30", "0.20"))]
    board, status, _ = grade(base, "2024-04", rule, expected=9, trial=True)
    assert status == "TRIAL_BOARD"
    assert [r["security_id"] for r in board if r["selected"]] == ["EXAMPLE:1", "EXAMPLE:2", "EXAMPLE:3"]
    assert board[3]["reason"] == "BELOW_RANK_LIMIT"
    assert grade(list(reversed(base)), "2024-04", rule, expected=9, trial=True)[0] == board

    missing = base[:-1] + [fixture(9, "")]
    missing_board, status, _ = grade(missing, "2024-04", rule, expected=9, trial=True)
    assert status == "TRIAL_BOARD" and missing_board[-1]["reason"] == "MISSING_MOMENTUM"
    assert sum(r["selected"] for r in missing_board) == 2
    assert grade(base[:6], "2024-04", rule, expected=9, trial=True)[1] == "DATA_INSUFFICIENT"

    no_match = [fixture(i, "0.2") for i in range(1, 10)]
    assert grade(no_match, "2024-04", rule, expected=9, trial=True)[1] == "NO_CANDIDATES"
    assert grade([], "2024-04", rule, expected=9, trial=True)[1] == "DATA_INSUFFICIENT"

    expired = {**base[0], "gp_at_archive": "100000000000", "gp_actual_available_utc": "2024-05-01T21:00:00+00:00"}
    assert grade(base, "2024-04", rule, expected=9, trial=True, fiscal_versions={"EXAMPLE:1": [expired]})[0] == board
    exact = {**expired, "gp_actual_available_utc": "2024-05-01T20:00:00+00:00"}
    with_exact = grade(base, "2024-04", rule, expected=9, trial=True, fiscal_versions={"EXAMPLE:1": [exact]})[0]
    assert with_exact[0]["gp_at"] == "100000000000"
    future_only = [expired, *base[1:]]
    failed = grade(future_only, "2024-04", rule, expected=9, trial=True)[0]
    assert failed[-1]["security_id"] == "EXAMPLE:1" and failed[-1]["reason"] == "MISSING_FISCAL"

    try:
        grade([base[0], *base], "2024-04", rule, expected=9, trial=True)
    except ValueError as exc:
        assert "duplicate" in str(exc)
    else:
        raise AssertionError("duplicate was accepted")
    result = {
        "blind_month": "2024-04", "identical_rows": len(actual),
        "mismatches": 0, "candidate_rows": sum(r["selected"] == "1" for r in actual),
        "rerun_files_byte_identical": True, "late_report_value_invariance": True, "exact_cutoff_included": True,
        "future_only_skipped": True, "partial_missing_skipped": True, "whole_input_missing": True,
        "ties_sorted_by_security_id": True, "candidate_shortage_keeps_smaller_board": True,
        "no_candidates_distinguished": True, "duplicate_rejected": True,
        "scope": "Trial ranking program against an independently computed historical answer and synthetic edges",
    }
    require_external_output(OUT, output)
    write_json(output, result)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=OUT / "程序验收.json")
    main(parser.parse_args().output)
