"""Use the already acquired SEC index to fetch one original terminal-event filing."""
import json
from pathlib import Path

from fetch_evidence import fetch_sources

root = Path(__file__).resolve().parent
prior = root.parent / "免费获取试验_2026-11-30/raw/SEC/BBBY_submissions.json"
index = json.loads(prior.read_text())["filings"]["recent"]
matches = [i for i, (form, date) in enumerate(zip(index["form"], index["filingDate"]))
           if form == "8-K" and date == "2023-09-29"]
assert len(matches) == 1
i = matches[0]
accession = index["accessionNumber"][i]
url = f"https://www.sec.gov/Archives/edgar/data/886158/{accession.replace('-', '')}/{index['primaryDocument'][i]}"
fetch_sources([("BBBY_terminal_8K", url, "html", "SEC original issuer filing linked from existing official index; verify terminal/cancellation events, not synthesize a delisting return")])
