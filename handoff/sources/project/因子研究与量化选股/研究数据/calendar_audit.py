"""Check existing real sample dates using the board's calendar environment."""
import json
from pathlib import Path

import exchange_calendars as xc
import pandas as pd

out = Path(__file__).resolve().parent
cal = xc.get_calendar("XNYS")
sessions = set(cal.sessions_in_range("2019-01-02", "2020-12-31").strftime("%Y-%m-%d"))
checks = []
for path in sorted((out.parent / "核查/OSAP_High52_2026-11-30").glob("*_daily.csv")):
    dates = set(pd.read_csv(path).date)
    checks.append({"path": str(path), "expected_XNYS_sessions": len(sessions),
                   "actual_unique_dates": len(dates), "missing_sessions": sorted(sessions - dates),
                   "non_sessions": sorted(dates - sessions),
                   "scope": "XNYS calendar only; not individual trading eligibility"})
(out / "calendar_checks.json").write_text(json.dumps(checks, ensure_ascii=False, indent=2) + "\n")
print(json.dumps(checks, ensure_ascii=False, indent=2))
