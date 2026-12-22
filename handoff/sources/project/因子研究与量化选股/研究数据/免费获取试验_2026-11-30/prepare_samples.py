"""Validate saved real downloads and retain successful and blocked joins.

The public WRDS demo is outside the working sample, used only for key plumbing.
It contains market vwretd, NOT individual-stock ret. Never use it as our labels.
"""
from datetime import datetime
import hashlib
import html
import io
import json
from pathlib import Path
import re
import zipfile
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
BOARD = ROOT.parents[1]
OUT = ROOT / "derived"
OUT.mkdir(exist_ok=True)


def main():
    manifest = json.loads((ROOT / "download_manifest.json").read_text())
    for record in manifest:
        if record["status"] == "downloaded_unvalidated":
            path = Path(record["path"])
            assert hashlib.sha256(path.read_bytes()).hexdigest() == record["sha256"], path

    # Public FF code ranges describe a taxonomy, not historical company membership.
    with zipfile.ZipFile(ROOT / "raw/French/Siccodes49.zip") as archive:
        assert archive.testzip() is None
        lines = archive.read("Siccodes49.txt").decode("utf-8").splitlines()
    ranges = []
    industry = None
    for line in lines:
        heading = re.match(r"^\s*(\d{1,2})\s+(\w+)\s+(.+)$", line)
        bounds = re.match(r"^\s*(\d{4})-(\d{4})\s*(.*)$", line)
        if bounds:
            assert industry is not None
            ranges.append({**industry, "sic_start": int(bounds[1]), "sic_end": int(bounds[2])})
        elif heading:
            industry = {"ff49_id": int(heading[1]), "ff49_short": heading[2], "ff49_name": heading[3].strip()}
    rules = pd.DataFrame(ranges)
    assert rules.ff49_id.nunique() == 49
    rules.to_csv(OUT / "ff49_ranges.csv", index=False)

    historical = []
    blocked = []
    for issuer in ["MSFT", "BBBY", "JPM"]:
        headerpath = ROOT / "raw/SEC" / f"{issuer}_2010_10K_header.sgml"
        header = headerpath.read_text()
        def tag(name):
            matches = re.findall(r"<" + name + r">([^\r\n<]+)", header)
            assert len(matches) == 1, (issuer, name, len(matches))
            return matches[0].strip()
        cik, sic, accession = tag("CIK"), int(tag("ASSIGNED-SIC")), tag("ACCESSION-NUMBER")
        ny = datetime.strptime(tag("ACCEPTANCE-DATETIME"), "%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("America/New_York"))
        utc = ny.astimezone(ZoneInfo("UTC")).isoformat()
        mapping = rules.loc[(rules.sic_start <= sic) & (sic <= rules.sic_end)]
        assert len(mapping) == 1, (issuer, sic, len(mapping))
        current = json.loads((ROOT / "raw/SEC" / f"{issuer}_submissions.json").read_text())
        indexname = {"MSFT": "MSFT_submissions_001.json", "BBBY": "BBBY_submissions_001.json", "JPM": "JPM_submissions_067.json"}[issuer]
        index = json.loads((ROOT / "raw/SEC" / indexname).read_text())
        pos = index["accessionNumber"].index(accession)
        assert pd.Timestamp(utc) == pd.Timestamp(index["acceptanceDateTime"][pos])
        assert index["form"][pos] == "10-K"
        row = {"probe_issuer": issuer, "cik": cik, "issuer_name_as_filed": tag("CONFORMED-NAME"),
               "accession": accession, "filing_date": index["filingDate"][pos],
               "accepted_at_utc": utc, "availability_status": "acceptance lower bound; dissemination/latency not independently measured",
               "sic_as_filed": f"{sic:04d}", "ff49_id": int(mapping.iloc[0].ff49_id),
               "ff49_short": mapping.iloc[0].ff49_short, "current_tickers_count": len(current.get("tickers", [])),
               "current_tickers_are_not_historical": True, "header_path": str(headerpath),
               "permno": None, "permno_match_status": "unresolved: no licensed/verified dated security bridge in these SEC files"}
        historical.append(row)
        blocked.append({"cik": cik, "accession": accession, "filing_month": int(index["filingDate"][pos][:7].replace("-", "")),
                        "target_key": "OSAP permno+yyyymm", "result": "NOT_MATCHED",
                        "reason": "SEC CIK identifies issuer, not CRSP security; current ticker not accepted as historical bridge"})
    pd.DataFrame(historical).to_csv(OUT / "historical_sic_ff49_sample.csv", index=False)
    pd.DataFrame(blocked).to_csv(OUT / "sec_to_osap_blocked_matches.csv", index=False)

    # Independent-source accounting check, not OSAP-equivalence acceptance.
    facts = json.loads((ROOT / "raw/SEC/MSFT_companyfacts.json").read_text())
    values = [x for x in facts["facts"]["us-gaap"]["Assets"]["units"]["USD"]
              if x.get("accn") == "0001193125-10-171791" and x.get("form") == "10-K"]
    points = {x["end"]: x["val"] for x in values}
    assert len(values) == 2 and set(points) == {"2009-06-30", "2010-06-30"}
    growth = (points["2010-06-30"] - points["2009-06-30"]) / points["2009-06-30"]
    assets = {"cik": "0000789019", "accession": "0001193125-10-171791", "units": "USD",
              "prior_end": "2009-06-30", "prior_assets": points["2009-06-30"],
              "end": "2010-06-30", "assets": points["2010-06-30"], "growth_decimal": growth,
              "filed": "2010-07-30", "status": "as-filed arithmetic probe, not OSAP at/PIT equivalence or score",
              "limitation": "No accepted historical PERMNO mapping; do not export as production factor input"}
    (OUT / "sec_asset_growth_arithmetic.json").write_text(json.dumps(assets, ensure_ascii=False, indent=2) + "\n")

    # Exact join of deliberately public dated demo rows, no subscription data.
    page = (ROOT / "raw/WRDS_demo/monthly_sample.html").read_text()
    pre = html.unescape(re.search(r"<pre[^>]*>(.*?)</pre>", page, re.I | re.S)[1])
    demo = pd.read_fwf(io.StringIO(pre.strip()))
    assert {"PERMNO", "DATE", "TICKER", "SHRCD", "PRC", "vwretd"}.issubset(demo.columns)
    demo["permno"] = pd.to_numeric(demo.PERMNO).astype("int64")
    demo["yyyymm"] = pd.to_numeric(demo.DATE).astype("int64") // 100
    assert not demo.duplicated(["permno", "yyyymm"]).any()
    raw = BOARD / "数据备份/OSAP_2026.10/公开数据/Firm Level Characteristics/Predictors.parquet"
    signals = pq.read_table(raw, columns=["permno", "yyyymm", "Mom12m", "AssetGrowth"],
                            filters=[("permno", "in", demo.permno.unique().tolist()),
                                     ("yyyymm", ">=", int(demo.yyyymm.min())),
                                     ("yyyymm", "<=", int(demo.yyyymm.max()))]).to_pandas()
    joined = demo.merge(signals, on=["permno", "yyyymm"], how="left", validate="one_to_one", indicator=True)
    joined["usage"] = "public demo key test, outside 2010-2025 working scope, not label/production universe"
    joined["vwretd_semantics"] = "market value-weighted return; NOT individual-stock return"
    joined.to_csv(OUT / "public_demo_osap_key_matches.csv", index=False)

    hf = json.loads((ROOT / "raw/OSAP/hf_dataset_info.json").read_text())
    filenames = [x["rfilename"] for x in hf["siblings"]]
    pd.DataFrame({"path": filenames}).to_csv(OUT / "osap_public_file_listing.csv", index=False)
    results = {"scope": "free source sample feasibility, not broad data-layer acceptance",
               "working_period": "2010-2025, configurable; no universe narrowed to probe names",
               "ff49_groups": int(rules.ff49_id.nunique()), "historical_sic_rows": len(historical),
               "sec_osap_accepted_matches": 0, "sec_osap_unresolved_rows": len(blocked),
               "public_demo_rows": len(joined), "public_demo_osap_key_matches": int(joined._merge.eq("both").sum()),
               "public_demo_date_range": [int(joined.yyyymm.min()), int(joined.yyyymm.max())],
               "public_demo_is_not_working_sample": True, "assets_arithmetic": assets,
               "osap_release_files": len(filenames), "osap_supplementary_bridge_file_found": False,
               "osap_listing_scope": "fixed release file list inspected; no assertion about all future author material",
               "download_successes": sum(x["status"] == "downloaded_unvalidated" for x in manifest),
               "download_failures": [x["url"] for x in manifest if x["status"] == "failed"],
               "next_open_labels_constructed": 0, "monthly_stock_return_labels_constructed": 0}
    (ROOT / "sample_results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
