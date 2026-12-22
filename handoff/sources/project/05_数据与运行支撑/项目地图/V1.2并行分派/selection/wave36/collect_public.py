"""Collect public issuer submission metadata and bounded source documents for the isolated audit."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from hashlib import sha256
from urllib.request import Request, urlopen
from urllib.error import URLError
import csv
import json
import threading
import time

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MASTER = PROJECT / "02_因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
CENSUS = HERE.parent / "wave35/WINDOW_CENSUS.csv"
AGENT = "Quant Research Evidence public filings contact.invalid"
gate = threading.Lock()
last_request = 0.0


def request(url, max_bytes):
    global last_request
    with gate:
        time.sleep(max(0.0, last_request + 0.23 - time.monotonic()))
        last_request = time.monotonic()
    with urlopen(Request(url, headers={"User-Agent": AGENT}), timeout=15) as response:
        data = response.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError("OUTSIDE_BOUNDED_SIZE")
    return data


def metadata(cik):
    url = "https://data.sec.gov/submissions/CIK" + cik + ".json"
    try:
        data = request(url, 8_000_000)
        payload = json.loads(data)
    except (OSError, ValueError, URLError) as error:
        return {"source": url, "error": str(error), "rows": []}
    fields = ("filingDate", "acceptanceDateTime", "form", "accessionNumber", "primaryDocument", "reportDate")
    rows = [dict(zip(fields, values)) for values in zip(*(payload["filings"]["recent"][key] for key in fields))
            if "2018-01-01" <= values[0] <= "2021-06-30" and values[2] in
            {"8-K", "8-K/A", "S-1", "S-1/A", "10-Q", "10-K", "20-F", "6-K", "424B4", "8-A12B", "25-NSE", "S-4", "S-4/A"}]
    return {"source": url, "content_sha256": sha256(data).hexdigest(),
            "issuer": payload["name"], "former_names": payload.get("formerNames", []),
            "archived_submission_lists": payload["filings"]["files"], "rows": rows}


def main():
    with CENSUS.open() as f:
        ids = {r["security_id"] for r in csv.DictReader(f)
               if r["sec_13f_unit_cusip_corroboration"] == "True" and r["known_reviewed_case"] == "False"}
    with MASTER.open() as f:
        issuers = {r["security_id"]: r["current_company_cik_candidate"] for r in csv.DictReader(f)
                   if r["security_id"] in ids}
    assert len(issuers) == len(ids) == 51
    ciks = sorted(set(issuers.values()))
    with ThreadPoolExecutor(max_workers=4) as pool:
        metadata_by_cik = dict(zip(ciks, pool.map(metadata, ciks), strict=True))
    (HERE / "PUBLIC_SEC_FILINGS.json").write_text(json.dumps({"issuers": issuers, "data": metadata_by_cik}, indent=2) + "\n")


if __name__ == "__main__":
    main()
