"""Offline bounded-source audit. Produces auxiliary evidence, no trading labels."""
import ast
import hashlib
from html import unescape
import io
import json
from pathlib import Path
import re
import tempfile

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
E = ROOT / "evidence"
OUT = ROOT / "derived"
DATA = ROOT.parent
PARQUET_BYTES = 190211072


def text(html):
    return " ".join(unescape(re.sub("<[^>]+>", " ", html)).split())


def main():
    requests = json.loads((ROOT / "request_manifest.json").read_text())
    for x in requests:
        if x.get("path"):
            assert hashlib.sha256(Path(x["path"]).read_bytes()).hexdigest() == x["sha256"]
        if x.get("error_path"):
            assert hashlib.sha256(Path(x["error_path"]).read_bytes()).hexdigest() == x["error_sha256"]

    footer = (E / "parquet_metadata.raw").read_bytes()
    metadata = pq.read_metadata(io.BytesIO(b"PAR1" + footer))
    assert metadata.schema.names == ["date", "open", "high", "low", "close", "adjusted_close", "volume", "symbol"]
    groups = []
    for i in range(metadata.num_row_groups):
        g = metadata.row_group(i)
        cols = [g.column(j) for j in range(g.num_columns)]
        cs = {c.path_in_schema: c for c in cols}
        groups.append(dict(group=i, rows=g.num_rows, symbol_min=cs["symbol"].statistics.min,
                           symbol_max=cs["symbol"].statistics.max, date_min=cs["date"].statistics.min,
                           date_max=cs["date"].statistics.max,
                           offset_start=min(c.dictionary_page_offset or c.data_page_offset for c in cols),
                           offset_end=max((c.dictionary_page_offset or c.data_page_offset) + c.total_compressed_size for c in cols)-1))
    (OUT / "row_group_metadata.json").write_text(json.dumps(groups, indent=2) + "\n")
    pd.DataFrame(groups).to_csv(OUT / "row_group_metadata.csv", index=False)
    symbol_bounds = sorted({v for g in groups for v in [g["symbol_min"], g["symbol_max"]]})
    pd.DataFrame({"observed_symbol_bound": symbol_bounds, "complete_symbol_list": False}).to_csv(OUT / "observed_symbol_lower_bound.csv", index=False)

    # Only one row group is materialized. The sparse temporary file is removed.
    g = groups[822]
    assert g["symbol_min"] == g["symbol_max"] == "AAPL"
    with tempfile.TemporaryFile(dir=ROOT) as f:
        f.truncate(PARQUET_BYTES)
        f.write(b"PAR1")
        f.seek(PARQUET_BYTES - len(footer)); f.write(footer)
        f.seek(g["offset_start"]); f.write((E / "parquet_rowgroup_822.raw").read_bytes())
        f.flush(); f.seek(0)
        aapl_group = pq.ParquetFile(f).read_row_group(822).to_pandas()
    aapl = aapl_group.loc[aapl_group.date.between("2020-08-03", "2020-09-03")].copy()
    msft_json = json.loads((E / "MSFT_2024_dividend_quoted.json").read_text())
    msft = pd.DataFrame([x["row"] for x in msft_json["rows"]]).sort_values("date")
    bbby_json = json.loads((E / "BBBY_2023_last_quoted.json").read_text())
    bbby = pd.DataFrame([x["row"] for x in bbby_json["rows"]]).sort_values("date")
    anomaly_json = json.loads((E / "price_anomalies.json").read_text())
    anomalies = pd.DataFrame([x["row"] for x in anomaly_json["rows"]])
    for name, frame in [("AAPL_action_window", aapl), ("MSFT_dividend_window", msft), ("BBBY_suspension_to_last", bbby)]:
        assert not frame.duplicated(["symbol", "date"]).any()
        assert not frame.isna().any().any()
        assert (frame[["open", "high", "low", "close", "adjusted_close"]] > 0).all().all()
        assert (frame.low <= frame[["open", "close"]].min(axis=1)).all()
        assert (frame.high >= frame[["open", "close"]].max(axis=1)).all()
        frame.to_csv(OUT / (name + ".csv"), index=False)
    anomalies.to_csv(OUT / "price_anomaly_sample.csv", index=False)

    apple = text((E / "Apple_split_release.html").read_text())
    microsoft = text((E / "MSFT_dividend_release.html").read_text())
    suspension = text((E / "BBBY_Nasdaq_suspension_8K.html").read_text())
    assert "August 31, 2020" in apple and "four-for-one stock split" in apple
    assert "May 15, 2024" in microsoft and "$0.75" in microsoft
    assert "May 3, 2023" in suspension and "suspend" in suspension.lower()
    a = aapl.set_index("date"); m = msft.set_index("date")
    factor = lambda row: float(row.adjusted_close / row.close)
    split_change = factor(a.loc["2020-08-31"]) / factor(a.loc["2020-08-28"])
    dividend_change = factor(m.loc["2024-05-15"]) / factor(m.loc["2024-05-14"])
    expected_dividend_factor = float(m.loc["2024-05-14", "close"] / (m.loc["2024-05-14", "close"] - .75))
    assert abs(split_change - 4) < 0.00001
    assert abs(dividend_change - expected_dividend_factor) < 0.000001
    assert (bbby.loc[bbby.date >= "2023-05-03", "symbol"] == "BBBY").all()

    # Preserve the real event and SEC acceptance time already acquired in round 1.
    index_path = next((DATA / "免费获取试验_2026-11-30").rglob("BBBY_submissions.json"))
    recent = json.loads(index_path.read_text())["filings"]["recent"]
    j = recent["accessionNumber"].index("0001193125-23-247428")
    events = [dict(symbol_candidate="AAPL", event="split", effective_date="2020-08-31", ratio_new_old=4,
                   cash_per_share=None, announcement_date="2020-07-30", available_at_exact=None,
                   source="Apple_split_release.html", status="issuer confirmed, selected case only"),
              dict(symbol_candidate="MSFT", event="cash_dividend", effective_date="2024-05-15", ratio_new_old=None,
                   cash_per_share=.75, currency="USD", record_date="2024-05-16", payment_date="2024-06-13",
                   announcement_date="2024-03-12", available_at_exact=None,
                   source="MSFT_dividend_release.html", status="issuer confirmed, selected case only"),
              dict(symbol_candidate="BBBY", event="original_common_shares_cancelled_without_consideration",
                   effective_date="2023-09-29", cash_per_share=0, available_at_exact=recent["acceptanceDateTime"][j],
                   source=str(DATA / "免费数据缺口攻关_第2轮/evidence/BBBY_terminal_8K.html"),
                   status="terminal fact retained; holding cash-flow ledger and tradability unresolved")]
    (OUT / "selected_issuer_events.json").write_text(json.dumps(events, ensure_ascii=False, indent=2) + "\n")

    # Parse author code as data, never execute its downloads, pickles or strategies.
    tree = ast.parse((E / "V1_random_selector.py").read_text())
    dictionaries = [n.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
                    and any(isinstance(t, ast.Name) and t.id == "SP500_TICKERS" for t in n.targets)]
    annual = ast.literal_eval(dictionaries[0])
    annual_rows = [dict(year=int(y), ticker=t, production_allowed=False, status="author annual candidate list, not validated common-stock qualification") for y, tickers in annual.items() for t in tickers]
    pd.DataFrame(annual_rows).to_csv(OUT / "author_annual_candidate_lists.csv", index=False)

    results = dict(grade="AUXILIARY_ONLY", accepted_next_open_labels=0, accepted_permno_bridge=0,
                   raw_csv_commit_reused="ba3a6907a29027b1f40da3381f3bc834e08e99a6",
                   converted_parquet_commit=json.loads((E / "HF_convert_revision.json").read_text())["sha"],
                   raw_csv_to_conversion_byte_equivalence_verified=False,
                   parquet_rows=metadata.num_rows, parquet_row_groups=metadata.num_row_groups,
                   date_min=min(g["date_min"] for g in groups), date_max=max(g["date_max"] for g in groups),
                   observed_symbols_lower_bound=len(symbol_bounds), complete_symbol_list=False,
                   aapl_window_rows=len(aapl), msft_window_rows=len(msft), bbby_window_rows=len(bbby),
                   split_adjustment_factor_change=split_change,
                   split_raw_close_change=float(a.loc["2020-08-31", "close"] / a.loc["2020-08-28", "close"] - 1),
                   split_vendor_adjusted_change=float(a.loc["2020-08-31", "adjusted_close"] / a.loc["2020-08-28", "adjusted_close"] - 1),
                   dividend_adjustment_factor_change=dividend_change,
                   dividend_factor_consistency_expected=expected_dividend_factor,
                   original_action_fields_present=False, issuer_events_retained=len(events),
                   bbby_prices_after_nasdaq_suspension_still_symbol_BBBY=True,
                   bbby_latest_price=str(bbby.date.max()), bbby_terminal_event="2023-09-29",
                   terminal_return_created=False,
                   viewer_anomaly_filter='"adjusted_close">=900000 OR "close"<=0',
                   viewer_anomaly_filtered_rows=anomaly_json["num_rows_total"], viewer_anomaly_sample_rows=len(anomalies),
                   viewer_revision_unreported=True,
                   author_candidate_year_min=min(annual), author_candidate_year_max=max(annual),
                   author_candidate_union=len({t for ts in annual.values() for t in ts}),
                   author_full_period_dirty_filter_is_not_pit=True,
                   author_dirty_filter_output="candidate ticker cache, not price CSV",
                   author_dirty_filter_proven_applied_to_published_prices=False,
                   price_input_retained_as_potential_source=True,
                   provider_for_published_eight_column_csv="UNKNOWN; FinMem Yahoo scalar example is not equivalent",
                   expansion_to_2010_2025_broad_common_stocks="NO-GO pending scope, coverage, upstream rights and event/identity contracts")
    (ROOT / "results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
