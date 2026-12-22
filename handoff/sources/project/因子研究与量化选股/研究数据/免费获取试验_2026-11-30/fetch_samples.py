"""Fetch a bounded set of public primary-source samples once; retain failures.

No keys, logins, purchases, raw CRSP mirrors or automatic retries.
"""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent
SOURCES = [
    ("SEC", "2010q1.zip", "https://www.sec.gov/files/dera/data/financial-statement-data-sets/2010q1.zip",
     "SEC officially publishes this quarterly research download; use subject to public access policy; issuer filings not blanket third-party data license", "https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets"),
    ("French", "Siccodes49.zip", "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/Siccodes49.zip",
     "Author's public research download; copyright retained; local research copy, no broad redistribution entitlement asserted", "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/det_49_ind_port.html"),
    ("SEC", "MSFT_submissions.json", "https://data.sec.gov/submissions/CIK0000789019.json",
     "SEC public submissions API, no key; metadata current snapshot, not historical PERMNO links", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "MSFT_submissions_001.json", "https://data.sec.gov/submissions/CIK0000789019-submissions-001.json",
     "SEC public historical submission index; filename supplied by downloaded submissions JSON; no PERMNO or historical SIC guarantee", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "MSFT_companyfacts.json", "https://data.sec.gov/api/xbrl/companyfacts/CIK0000789019.json",
     "SEC public as-filed XBRL facts API, no key; issuer values require accession/version selection", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "MSFT_2010_10K_header.sgml", "https://www.sec.gov/Archives/edgar/data/789019/000119312510171791/0001193125-10-171791.hdr.sgml",
     "SEC original submission header; accession discovered in downloaded official historical submissions index", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "BBBY_submissions.json", "https://data.sec.gov/submissions/CIK0000886158.json",
     "SEC public issuer index; historical delisted-company probe, not selected from current listed universe", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "JPM_submissions.json", "https://data.sec.gov/submissions/CIK0000019617.json",
     "SEC public issuer index; distinct-industry connection probe only", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "BBBY_submissions_001.json", "https://data.sec.gov/submissions/CIK0000886158-submissions-001.json",
     "SEC historical submissions file linked by downloaded issuer index", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("SEC", "JPM_submissions_067.json", "https://data.sec.gov/submissions/CIK0000019617-submissions-067.json",
     "SEC historical submissions file covering 2010, selected from downloaded issuer index by date range", "https://www.sec.gov/search-filings/edgar-application-programming-interfaces"),
    ("WRDS_demo", "monthly_sample.html", "https://wrds-www.wharton.upenn.edu/demo/compustat/data/",
     "WRDS deliberately public demo output only; not permission to query subscription data or reuse general CRSP rows", "https://wrds-www.wharton.upenn.edu/demo/compustat/data/"),
    ("Nasdaq_WIKI", "two_symbols_five_days.csv", "https://data.nasdaq.com/api/v3/datatables/WIKI/PRICES.csv?ticker=MSFT%2CIBM&date.gte=2010-01-04&date.lte=2010-01-08",
     "Official WIKI product page declares community-curated prices public domain; endpoint access/account availability still tested, not bypassed", "https://data.nasdaq.com/databases/WIKIP"),
    ("OSAP", "hf_dataset_info.json", "https://huggingface.co/api/datasets/OpenSourceAP/CrossSection/revision/dd1054254c4501776432caa6d7ce5ecd9586f6a9",
     "Author's HF dataset metadata; published signals CC BY4.0 as dataset card; no entitlement to raw CRSP inferred", "https://www.openassetpricing.com/data/")]


def main():
    log = ROOT / "download_manifest.json"
    previous = json.loads(log.read_text()) if log.exists() else []
    tried = {x["url"] for x in previous}
    for source, filename, url, license_note, basis in SOURCES:
        if url in tried:
            continue
        folder = ROOT / "raw" / source
        folder.mkdir(parents=True, exist_ok=True)
        record = {"source": source, "url": url, "license_basis_url": basis, "license_status": license_note,
                  "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "path": str(folder / filename),
                  "download_cap_bytes": 16 * 1024 * 1024, "status": "pending"}
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "QuantResearch/0.1 (public data feasibility study)"})
            with urllib.request.urlopen(request, timeout=35) as response:
                payload = response.read(record["download_cap_bytes"] + 1)
                if len(payload) > record["download_cap_bytes"]:
                    raise ValueError("Response exceeded bounded sample download cap")
                record.update(http_status=response.status, final_url=response.url,
                              content_type=response.headers.get("Content-Type"),
                              last_modified=response.headers.get("Last-Modified"))
            (folder / filename).write_bytes(payload)
            record.update(status="downloaded_unvalidated", bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())
        except Exception as error:
            record.update(status="failed", error_type=type(error).__name__, error=str(error))
            if isinstance(error, urllib.error.HTTPError):
                record["http_status"] = error.code
                body = error.read(4096)
                errpath = folder / (filename + ".error.txt")
                errpath.write_bytes(body)
                record["error_body_path"] = str(errpath)
                record["error_body_sha256"] = hashlib.sha256(body).hexdigest()
        previous.append(record)
        log.write_text(json.dumps(previous, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({k: record[k] for k in ["source", "status", "path", "bytes", "error"] if k in record}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
