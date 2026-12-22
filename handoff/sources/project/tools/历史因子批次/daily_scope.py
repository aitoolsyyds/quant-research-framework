"""Verify historical XNAS eligibility axes. Date reconstruction only, never proof of arrival."""
from collections import Counter
import csv
from datetime import datetime, timedelta
import gzip
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import 计划 as plan

INDEX = plan.BOARD / "中控/新中控接手_2026-12-01/C136全日资格4024日采用索引_v1.json"
SHA = "0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd"
OUT = plan.LIBRARY / "公共输入/逐日资格/C136-v1"
CODES = {"EXCLUDED": 0, "ELIGIBLE": 1, "UNKNOWN": 2}


def check(ok, label):
    if not ok:
        raise ValueError(label)


def pinned(pin):
    path = Path(pin["path"])
    check(plan.digest(path) == pin["sha256"], path)
    return path


def year_data(year, ref, calendar, days):
    files = {key: pinned(ref[key]) for key in ("array", "index", "commit", "root_verification")}
    idx = plan.load(files["index"])
    check(idx["state_codes"] == CODES and idx["observation_year"] == year, year)
    check(idx["strict_known_at_proven"] is False, year)
    with np.load(files["array"], allow_pickle=False) as data:
        ids, states, reasons, dates = (data[k] for k in ("native", "state", "reason", "date"))
    check(len(set(ids)) == len(ids) == 21052, year)
    check(states.shape == reasons.shape == (len(days), len(ids)), year)
    check(len(days) == ref["observations"], year)
    totals = Counter()
    for day, date, row, reason, appt, entry in zip(
            days, dates, states, reasons, idx["appointments"], idx["dates"], strict=True):
        decision, close = calendar[day]
        check(appt["observation_session"] == day and
              decision == date == entry["date"] == appt["decision_session"], day)
        check(appt["qualification_asof_at"] == appt["quote_ready_at"] == close.isoformat()
              and appt["score_at"] == (close + timedelta(seconds=1)).isoformat(), day)
        check(appt["actual_available_at"] is None and appt["actual_published_at"] is None
              and appt["strict_known_at_proven"] is False, day)
        lookup = idx["reason_codes_by_decision_date"][date]
        check(sorted(lookup.values()) == list(range(len(lookup))), day)
        codes = np.zeros(len(lookup), dtype=np.uint8)
        for name, code in lookup.items():
            codes[code] = 2 if name.startswith("UNKNOWN_") else int(name == "ELIGIBLE_VENDOR_RECONSTRUCTION")
        check(np.array_equal(codes[reason], row), day)
        counts = {k: int((row == v).sum()) for k, v in CODES.items()}
        check(counts == entry["counts"], day)
        totals.update(counts)
    check(dict(totals) == ref["counts"], year)
    return ids, states, idx


def audit():
    plan.verify_plan_files()
    root = plan.load(pinned({"path": INDEX, "sha256": SHA}))
    sources = plan.load(plan.PLAN / "公共输入候选索引.json")
    roster, cal = (Path(sources[k]["path"]) for k in ("roster", "calendar"))
    sha = plan.digest(roster)
    check(sha == plan.load(plan.PLAN / "首批输入覆盖预检-20261212.json")["roster_sha256"], roster)
    with gzip.open(cal, "rt") as f:
        sessions = [(r["session_date"], datetime.fromisoformat(r["close"])) for r in csv.DictReader(f)]
    calendar = dict(zip([d for d, _ in sessions], sessions[1:]))
    days = [r["trade_date"] for r in plan.read_csv(plan.PLAN / "交易日.csv")]
    check(days == [d for d, _ in sessions if "2015" <= d[:4] <= "2025"], "calendar")
    ends = {d[:7]: d for d in days}
    table = pq.read_table(roster, columns=["last_month_session", "permaticker", "eligible", "eligibility_unknown"],
                          filters=[("score_month", ">=", 201501), ("score_month", "<=", 202512)])
    monthly = {k: g for k, g in table.to_pandas().groupby("last_month_session")}
    check(set(monthly) == set(ends.values()), "month ends")
    rows, comparisons = [], {}
    axis = None
    for year in map(str, range(2015, 2026)):
        ids, states, idx = year_data(year, root["years"][year], calendar,
                                      [d for d in days if d.startswith(year)])
        if axis is None:
            axis = ids
        check(np.array_equal(ids, axis), year)
        for i, (entry, appt) in enumerate(zip(idx["dates"], idx["appointments"], strict=True)):
            date = entry["date"]
            rows.append(dict(observation=appt["observation_session"], decision=date,
                             modeled_close=appt["qualification_asof_at"], year=year,
                             row_index=i, **entry["counts"]))
            if date in monthly:
                frame = monthly[date].set_index("permaticker")
                check(frame.index.is_unique and len(frame) == len(ids) and frame.index.isin(ids).all(), date)
                aligned = frame.loc[ids]
                check(not aligned.isnull().any().any(), date)
                expected = aligned.eligible.astype(int) + 2 * aligned.eligibility_unknown.astype(int)
                comparisons[date] = int((expected.to_numpy() != states[i]).sum())
    check(set(comparisons) == set(monthly), "coverage")
    return dict(source=str(INDEX), source_sha256=SHA, calendar_sha256=plan.digest(cal),
                monthly_sha256=sha, code_sha256=plan.digest(Path(__file__)),
                strict_known_at_proven=False, actual_available_at=None,
                monthly_mismatches=comparisons, days=rows,
                totals={k: sum(r[k] for r in rows) for k in CODES})


if __name__ == "__main__":
    plan.require_external_output(OUT)
    OUT.mkdir(parents=True, exist_ok=True)
    with plan.external_output_lock(OUT / "audit.lock"):
        result = audit()
        name = OUT / ("逐日资格核对-" + result["code_sha256"][:12] + ".json")
        plan.require_external_output(name)
        if not name.exists():
            with plan.TemporaryDirectory(dir=OUT) as tmp:
                draft = Path(tmp) / name.name
                plan.put_json(draft, result)
                check(plan.load(draft) == result, draft)
                draft.rename(name)
        check(plan.load(name) == result, name)
        print(len(result["days"]), result["totals"], sum(result["monthly_mismatches"].values()))
