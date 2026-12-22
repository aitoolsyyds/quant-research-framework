"""Produce the independent historical answer before running the monthly CLI."""

from bisect import bisect_left, bisect_right
import csv
from fractions import Fraction
from pathlib import Path
import json

OUT = Path(__file__).resolve().parent / "产物"
CHECK_MONTH = "2024-04"


def main():
    with (OUT / "pilot.csv").open(encoding="utf-8-sig") as stream:
        rows = [r for r in csv.DictReader(stream) if r["month"] == CHECK_MONTH]
    rule = json.loads((OUT / "冻结规则.json").read_text())
    assert len(rows) == 400
    assert rule["variant"] == "momentum"
    metric = "momentum"
    eligible = [r for r in rows if r["momentum"] and r["gp_at_archive"]]
    values = sorted(Fraction(r[metric]) for r in eligible)
    ordered = sorted(eligible, key=lambda r: (-Fraction(r[metric]), r["security_id"]))
    output = []
    for position, r in enumerate(ordered, 1):
        value = Fraction(r[metric])
        below = bisect_left(values, value)
        equal = bisect_right(values, value) - below
        percentile = Fraction(2 * below + equal, 2 * len(values))
        selected = position <= len(values) // 3 and percentile >= Fraction(2, 3)
        reason = "INCLUDED" if selected else "BELOW_SCORE_THRESHOLD" if percentile < Fraction(2, 3) else "BELOW_RANK_LIMIT"
        output.append((r["security_id"], position, int(selected), reason))
    scored = {row[0] for row in output}
    for r in sorted(rows, key=lambda row: row["security_id"]):
        if r["security_id"] not in scored:
            output.append((r["security_id"], "", 0,
                           "MISSING_MOMENTUM" if not r["momentum"] else "MISSING_FISCAL"))
    with (OUT / "盲核-2024-04-预期.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(("security_id", "rank", "selected", "reason"))
        writer.writerows(output)
    print(f"Blind answer: {len(output)} rows, {sum(r[2] for r in output)} candidates.")


if __name__ == "__main__":
    main()
