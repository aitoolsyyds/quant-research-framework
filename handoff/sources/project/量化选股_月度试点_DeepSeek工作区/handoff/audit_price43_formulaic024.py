"""Prove the one held Formulaic 024 comparison against its exact raw-price window."""

from datetime import date
from fractions import Fraction
import gzip
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import archive_grid, daily_price_roster, typed_quotes
from price43_finite_cohort import LOOKBACK, frozen_series, prepare
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


def main():
    sid = "FORMULAIC101:024"
    period = "202410"
    native = 634376
    target = date(2024, 10, 31)
    handoff = ROOT / "handoff"
    receipt = ROOT / "runs/price43-expressions-202410-offset350-n50/receipt.json"
    raw = receipt.with_name("raw.jsonl.gz")
    saved = json.loads(receipt.read_bytes())
    scope = handoff / "余下158项日频范围与种子.json"
    assert saved["raw_sha256"] == hash_file(raw) and saved["scope_sha256"] == hash_file(scope)
    with gzip.open(raw, "rt", encoding="utf-8") as stream:
        row, = [item for item in map(json.loads, stream) if item["source_id"] == sid
                and item["security_id"] == f"SHARADAR:{native}" and item["period_id"] == target.isoformat()]
    assert row["state"] == "HELD_INDEPENDENT_DISAGREEMENT"
    roster, digest, _, _ = daily_price_roster(period)
    assert native in roster[350:400] and digest == saved["roster_sha256"]
    plan = json.loads(scope.read_bytes())
    cal = pilot_inputs.calendar()
    grid = sorted(cal)
    ready = pilot_inputs.delivery_index(grid, cal)
    start = grid.index(date.fromisoformat(plan["months"][period]["first_session"])) - LOOKBACK
    days = grid[start:grid.index(target) + 1]
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = typed_quotes([native], days[0], target, manifest, ("close",))
    close_quotes = {key: dict(value) for key, value in quotes.items()}
    for _ in archive_grid([native], days, {day: cal[day][1] for day in days}, ready, close_quotes,
                          manifest["snapshot_id"]):
        pass
    closes = [prepare(quotes.get((native, day)), "close") for day in days]
    window = closes[-200:]
    assert len(window) == 200 and None not in window
    exact = list(map(Fraction, window))
    ratio = (sum(exact[100:]) - sum(exact[:100])) / (100 * exact[99])
    excess = ratio - Fraction(1, 20)
    assert excess > 0 and ratio > Fraction(0.05)
    assert window[-4] - window[-1] == row["observed"][1]
    replay = frozen_series(WorkspaceRuntime(), sid, "close_series", {"close": closes})[-1]
    assert ["FINITE", replay] == row["observed"]
    proof = {key: row[key] for key in ("source_id", "security_id", "period_id", "component_id",
                                       "observed", "independent")}
    proof.update(state="FINITE", raw=replay, receipt=str(receipt.relative_to(ROOT)),
                 receipt_sha256=hash_file(receipt), source_snapshot=manifest["snapshot_id"],
                 window_start=days[-200].isoformat(), window_end=target.isoformat(),
                 input_row_locators=[str(quotes[native, day]["source_row_id"]) for day in days[-200:]],
                 exact_ratio=str(ratio), threshold="1/20", exact_threshold_excess=str(excess),
                 branch="CLOSE_LAG_3_MINUS_CURRENT")
    path = handoff / "日频43项表达式024阈值复核.json"
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(json.dumps({"proved_binary64_boundary": [proof]}, ensure_ascii=False, indent=2).encode())
    Path(temp.name).replace(path)
    assert json.loads(path.read_bytes())["proved_binary64_boundary"] == [proof]
    print({"threshold_excess": str(excess), "raw": replay})


if __name__ == "__main__":
    main()
