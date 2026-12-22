"""Replay the last archived eligibility month and check 2026 input feasibility."""

from collections import Counter, defaultdict
from contextlib import redirect_stdout
from datetime import date
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from history import INPUTS, PROJECT, inputs, schedule, sha
from research import OUT, RULE_FILE

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import require_external_output

REFERENCE = Path(INPUTS["datasets"]["eligibility"])
BUILDER = REFERENCE.parents[1] / "build_membership_v2.py"
FIELD = ("score_month", "permaticker", "security_id", "ticker_canonical", "eligible", "eligibility_unknown",
         "eligibility_reason", "category_snapshot", "exchange_reconstructed", "life_start_date",
         "last_trade_exit_date", "venue_evidence_basis", "last_month_session", "eligibility_asof_utc")
CLOSED = {202512, *(202600 + month for month in range(1, 12))}


def replay(target):
    # The owning source uses fixed 2010–2025 dates. Run only the original
    # December control and the next months, with no changes to the owning file.
    source = BUILDER.read_text()
    old = "for year in range(2010,2026):\n        for month in range(1,13):"
    if source.count(old) != 1:
        raise RuntimeError("The source builder's date loop changed")
    new = "for year in (2025, 2026):\n        for month in range(1,13):\n            if year*100+month not in CLOSED:\n                continue"
    code = compile(source.replace(old, new), str(BUILDER), "exec")
    namespace = {"__name__": "_research_eligibility_preflight", "__file__": str(BUILDER), "CLOSED": CLOSED}
    exec(code, namespace)
    namespace["ROOT"] = target
    with redirect_stdout(io.StringIO()):
        namespace["main"]()
    return target / "derived/monthly_eligibility_native.parquet"


def verify(control, actual):
    if len(control) != len(actual):
        raise RuntimeError("Historical control has a different size")
    prior = {r["security_id"]: r for r in control}
    now = {r["security_id"]: r for r in actual}
    if len(control) != len(prior) or prior != now:
        missing = len(prior.keys() - now.keys())
        changed = sum(prior[k] != now[k] for k in prior.keys() & now.keys())
        raise RuntimeError(f"Historical control differs: missing={missing}, different={changed}")


def feature_dates_source():
    data = inputs.store_manifest()["source"]
    path = Path(data["path"])
    parquet = pq.ParquetFile(path)
    column = parquet.schema_arrow.names.index("date")
    last = max(parquet.metadata.row_group(i).column(column).statistics.max
               for i in range(parquet.num_row_groups))
    return path, last


def main():
    require_external_output(OUT)
    cal = inputs.calendar()
    sessions, by_day, month_end = schedule(cal)
    # November is covered by the calendar; the source stops before its last session.
    stocks, stock_max = feature_dates_source()
    selected = sorted(month_end[f"2026-{i:02d}"].isoformat() for i in range(1, 12))
    day_data = pq.read_table(stocks, columns=["date", "ticker"],
                             filters=[("date", "in", selected)]).to_pylist()
    quoted = defaultdict(set)
    for row in day_data:
        quoted[row["date"]].add(row["ticker"])
    projection = inputs.projection()
    with TemporaryDirectory(prefix=".eligibility-preflight-", dir=OUT) as tmp:
        generated = replay(Path(tmp))
        original = pq.read_table(REFERENCE, filters=[("score_month", "=", 202512)], columns=list(FIELD)).to_pylist()
        groups = defaultdict(list)
        for row in pq.read_table(generated, columns=list(FIELD)).to_pylist():
            groups[row["score_month"]].append(row)
        verify(original, groups[202512])
        reports = []
        for month, rows in sorted(groups.items()):
            if month == 202512:
                continue
            d = date.fromisoformat(rows[0]["last_month_session"])
            score_day = str(d)
            ix = by_day[d]
            exit_index = ix + 22
            if exit_index >= len(sessions):
                exit_day = None
            else:
                exit_day = str(sessions[exit_index])
            local_pool = [r for r in rows if r["eligible"] and not r["eligibility_unknown"]
                          and r["category_snapshot"] in inputs.CENSUS_CATEGORIES]
            eligible_items = Counter(r["venue_evidence_basis"] for r in local_pool)
            quoted_count = sum(projection.get(r["permaticker"]) in quoted[score_day] for r in local_pool)
            reports.append({
                "month": month, "session": score_day, "reconstructed_domestic_common": len(local_pool),
                "has_exact_session_quote": quoted_count, "membership_basis": dict(eligible_items),
                "planned_observation_end": exit_day, "source_reaches_observation_end": bool(exit_day and exit_day <= stock_max),
            })
        receipt = {
            "historical_control": {"month": 202512, "rows_identical": len(original), "fields": FIELD},
            "months": reports, "source_price_last_date": stock_max,
            "months_with_quote_coverage_for_the_calendar_endpoint": sum(r["source_reaches_observation_end"] for r in reports),
            "frozen_rule_sha256": sha(RULE_FILE), "membership_builder_sha256": sha(BUILDER),
            "eligibility_source_sha256": sha(REFERENCE),
            "price_fields_read": ["date", "ticker"], "outcomes_opened": False,
            "limits": ["Eligibility is a reconstructed input, not a vendor receipt-time confirmation",
                       "Quote presence is not a valid open, full outcome, liquidity or fiscal-coverage check",
                       "No scoring, return reading, order or shared publication was launched"],
        }
        newfile = Path(tmp) / "2026资格与行情可行性.json"
        newfile.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        newfile.replace(OUT / newfile.name)
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
