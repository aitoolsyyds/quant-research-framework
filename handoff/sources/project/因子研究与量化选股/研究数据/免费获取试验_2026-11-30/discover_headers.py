"""Discover small historical headers from saved SEC indexes, then fetch once."""
import json
from pathlib import Path

import fetch_samples

root = Path(__file__).resolve().parent
sources = []
for issuer, cik, indexfile in [("BBBY", "886158", "BBBY_submissions_001.json"),
                              ("JPM", "19617", "JPM_submissions_067.json")]:
    data = json.loads((root / "raw/SEC" / indexfile).read_text())
    matches = [i for i, (form, date) in enumerate(zip(data["form"], data["filingDate"]))
               if form == "10-K" and date.startswith("2010")]
    if len(matches) != 1:
        raise ValueError(f"Expected one 2010 10-K for {issuer}, found {len(matches)}")
    accession = data["accessionNumber"][matches[0]]
    url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{accession}.hdr.sgml"
    sources.append(("SEC", f"{issuer}_2010_10K_header.sgml", url,
                    "SEC original header; accession discovered in downloaded official historical index; not a third-party mirror",
                    "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"))

(root / "discovered_sources.json").write_text(json.dumps(sources, ensure_ascii=False, indent=2) + "\n")
fetch_samples.SOURCES = sources
fetch_samples.main()
