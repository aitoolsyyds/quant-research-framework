"""Offline validation and conditional joins of new real probes.

No accepted production bridge or execution labels are emitted. Auxiliary returns
are based on the vendor's adjusted_close, whose action semantics remain unverified.
"""
from html import unescape
from html.parser import HTMLParser
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
BOARD = ROOT.parents[1]
PROJECT = BOARD.parent
OUT = ROOT / "derived"


class TableRows(HTMLParser):
    def __init__(self):
        super().__init__()
        self.rows, self.row, self.cell = [], [], None

    def handle_starttag(self, tag, attrs):
        if tag == "tr":
            self.row = []
        if tag in {"th", "td"}:
            self.cell = []

    def handle_data(self, value):
        if self.cell is not None:
            self.cell.append(value)

    def handle_endtag(self, tag):
        if tag in {"th", "td"} and self.cell is not None:
            self.row.append(" ".join("".join(self.cell).split()))
            self.cell = None
        if tag == "tr" and self.row:
            self.rows.append(self.row)


def main():
    OUT.mkdir(exist_ok=True)
    for name in ["request_manifest.json", "probe_requests.json"]:
        for record in json.loads((ROOT / name).read_text()):
            if record.get("path"):
                assert hashlib.sha256(Path(record["path"]).read_bytes()).hexdigest() == record["sha256"]

    page = (ROOT / "evidence/WRDS_classroom_changes.html").read_text()
    assert "S&amp;P 500 Constituent Changes Over Time" in page or "Constituent Changes Over Time" in page
    parser = TableRows()
    parser.feed(page)
    rows = [r for r in parser.rows if len(r) == 6 and r[0] in {"Added", "Removed"}]
    members = pd.DataFrame(rows, columns=["event", "permno", "company", "tickers_list", "index_start", "index_end"])
    members["permno"] = pd.to_numeric(members.permno).astype(int)
    members = members.drop_duplicates(["permno", "company", "tickers_list", "index_start", "index_end"])
    members["relationship"] = "index membership, NOT listing life or dated ticker history"
    members["production_allowed"] = False
    members.to_csv(OUT / "public_classroom_membership_evidence.csv", index=False)
    probes = members.loc[members.permno.isin([81055, 77659, 47896])].copy()
    assert len(probes) == 3
    paper_table = (ROOT / "evidence/author_page51.txt").read_text()
    assert re.search(r"COF\s+Capital one financial corp\.\s+81055", paper_table)
    assert re.search(r"BBBY\s+Bed bath & beyond inc\.\s+77659", paper_table)
    probes["identity_status"] = "selected public-source spot-check only; ticker history interval unverified"
    probes.to_csv(OUT / "selected_identity_candidates.csv", index=False)

    types = json.loads((ROOT / "evidence/OpenFIGI_id_types.json").read_text())["values"]
    assert "PERMNO" not in types and "ID_PERMNO" not in types
    requests = json.loads((ROOT / "evidence/OpenFIGI_three_public_tickers.request.json").read_text())
    responses = json.loads((ROOT / "evidence/OpenFIGI_three_public_tickers.raw").read_text())
    assert len(requests) == len(responses) == 3
    figi = []
    for query, response in zip(requests, responses):
        for row in response.get("data", [{}]):
            figi.append({"requested_ticker": query["idValue"], **row,
                         "warning": response.get("warning"), "as_of_date_supported": False,
                         "permno_bridge_present": False})
    pd.DataFrame(figi).to_csv(OUT / "openfigi_identifier_probe.csv", index=False)

    raw = (ROOT / "evidence/FINSABER_V1_price_prefix.raw").read_bytes()
    # Discard the final incomplete CSV record, preserving the source prefix untouched.
    daily = pd.read_csv(io.BytesIO(raw[:raw.rfind(b"\n") + 1]))
    assert set(daily.symbol) == {"COF"}
    assert daily.date.is_monotonic_increasing
    assert (daily[["open", "high", "low", "close"]] > 0).all().all()
    assert (daily.high >= daily.low).all()
    assert not daily.duplicated(["symbol", "date"]).any()
    assert not daily.isna().any().any()
    violations = ((daily.low > daily[["open", "close"]].min(axis=1)) |
                  (daily.high < daily[["open", "close"]].max(axis=1)))
    assert not violations.any()
    assert (daily.adjusted_close > 0).all() and (daily.volume >= 0).all()
    daily.to_csv(OUT / "COF_daily_partial_sample.csv", index=False)

    # Calendar validation uses the existing board environment; nothing is installed.
    code = """import json,exchange_calendars as xc,pandas as pd
s=xc.get_calendar('XNYS',start='2000-01-01',end='2018-12-31').sessions
d=pd.DataFrame({'date':s.strftime('%Y-%m-%d'),'month':s.strftime('%Y-%m')})
print(json.dumps(d.groupby('month').date.max().to_dict()))
"""
    completed = subprocess.run([str(BOARD / ".venv/bin/python"), "-c", code], check=True, capture_output=True, text=True)
    month_ends = json.loads(completed.stdout)
    daily["month"] = daily.date.str[:7]
    monthly = daily.groupby("month", as_index=False).last()
    monthly["expected_month_end"] = monthly.month.map(month_ends)
    incomplete = monthly.loc[monthly.date != monthly.expected_month_end].copy()
    incomplete.to_csv(OUT / "partial_months_excluded.csv", index=False)
    monthly = monthly.loc[monthly.date == monthly.expected_month_end].copy()
    periods = pd.PeriodIndex(monthly.month, freq="M")
    assert (periods[1:].astype(int) - periods[:-1].astype(int) == 1).all()
    monthly["aux_return_decimal"] = monthly.adjusted_close.pct_change(fill_method=None)
    monthly["label_yyyymm"] = monthly.month.str.replace("-", "").astype(int)
    monthly["signal_yyyymm"] = [int(str(p - 1).replace("-", "")) for p in periods]
    aux = monthly.loc[(monthly.signal_yyyymm >= 201001) & (monthly.signal_yyyymm <= 201705)].copy()
    aux["permno_candidate"] = 81055
    aux["grade"] = "AUX_CONDITIONAL_ID_VENDOR_ADJUSTED_CLOSE; not accepted total return/execution"
    aux["interval"] = "previous month close to current month close; not following-session open"
    aux["production_allowed"] = False
    aux.to_csv(OUT / "COF_monthly_aux_returns.csv", index=False)
    signals_path = BOARD / "数据备份/OSAP_2026.10/公开数据/Firm Level Characteristics/Predictors.parquet"
    signals = pq.read_table(signals_path, columns=["permno", "yyyymm", "Mom12m", "AssetGrowth"],
                            filters=[("permno", "=", 81055), ("yyyymm", ">=", 201001), ("yyyymm", "<=", 201705)]).to_pandas()
    joined = aux.merge(signals, left_on=["permno_candidate", "signal_yyyymm"], right_on=["permno", "yyyymm"],
                       how="left", validate="one_to_one", indicator=True)
    assert joined._merge.eq("both").all()
    joined.to_csv(OUT / "COF_aux_osap_conditional_matches.csv", index=False)

    delisted = json.loads((ROOT / "evidence/FINSABER_delisted_last100.json").read_text())
    dead = pd.DataFrame([x["row"] for x in delisted["rows"]])
    assert not dead.empty and set(dead.symbol) <= {"BBBY", "BBBYQ"}
    dead.to_csv(OUT / "BBBY_terminal_price_probe.csv", index=False)
    terminal = unescape(re.sub("<[^>]+>", " ", (ROOT / "evidence/BBBY_terminal_8K.html").read_text()))
    terminal = " ".join(terminal.split())
    assert "September 29, 2023" in terminal and "cancelled on the Effective Date without consideration and have no value" in terminal
    dead_check = {"price_sample_latest_date": dead.date.max(), "filtered_total_2023_rows": delisted.get("num_rows_total"),
                  "source_index_zero_based_first_row": int(delisted["rows"][0]["row_idx"]),
                  "original_issuer_terminal_date": "2023-09-29", "terminal_zero_consideration_verified": True,
                  "terminal_return_constructed": False, "reason": "prices stop before cancellation; no full cash/action/exit history; do not invent delisting return"}
    (OUT / "delisting_coverage_check.json").write_text(json.dumps(dead_check, ensure_ascii=False, indent=2) + "\n")

    wsz = pd.read_csv(ROOT / "evidence/WSZ_returns.csv")
    wsz_meta = json.loads((ROOT / "evidence/WSZ_metadata.json").read_text())
    assert hashlib.sha256((ROOT / "evidence/WSZ_returns.csv").read_bytes()).hexdigest() == wsz_meta["csv_sha256"]
    assert "1y_total_return_pct" in wsz and "date" not in wsz and "permno" not in wsz
    zenodo = json.loads((ROOT / "evidence/RiskBudgeting_Zenodo.json").read_text())
    results = {"period": "2010-2025 broad US common stocks remains unchanged",
               "new_source_tests_only": True, "wrds_public_event_rows": len(rows),
               "wrds_public_membership_records_after_dedup": len(members),
               "membership_snapshot_max_end": members.index_end.max(), "membership_not_ticker_history": True,
               "daily_price_sample_rows": len(daily), "daily_sample_date_range": [daily.date.min(), daily.date.max()],
               "conditional_monthly_aux_matches": len(joined), "aux_signal_month_range": [int(aux.signal_yyyymm.min()), int(aux.signal_yyyymm.max())],
               "aux_holding_return_month_range": [int(aux.label_yyyymm.min()), int(aux.label_yyyymm.max())],
               "accepted_historical_permno_bridges": 0, "accepted_production_labels": 0, "next_open_labels": 0,
               "delisting_check": dead_check, "wsz_rows": len(wsz), "wsz_is_historical_monthly_panel": False,
               "risk_budgeting_access": zenodo["metadata"]["access_right"],
               "risk_budgeting_embargo_date": zenodo["metadata"]["embargo_date"],
               "openfigi_supported_id_types": len(types), "openfigi_accepts_permno": False,
               "openfigi_delisted_bbbyq_found": any(x.get("ticker") == "BBBYQ" for x in figi)}
    (ROOT / "results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
