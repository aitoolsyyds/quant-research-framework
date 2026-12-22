"""Capture public FINRA daily volume and SEC filing metadata for Wave 12."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
FINRA = {
    ("CNMS", "20210601"): "GNRS WTRE HCAP HOLUU HECCU ACACU".split(),
    ("CNMS", "20210701"): "WTRE APXT APXTU FCAC ANDA TLND SVACU ROCCU RSVAU ASTRW TALKW MYPSW".split(),
    ("CNMS", "20210802"): "AVPT AVPTW RSVRW ENVXW CYXT CYXTW SNAX SHCR TLND".split(),
    ("FORF", "20210701"): ["GNRS"],
}
EDGAR = {
    "gnrs": (1790665, ["0001213900-21-033132", "0001213900-21-033553"]),
    "wtre": (1601669, ["0001354457-21-000752", "0001601669-21-000048", "0001601669-21-000064"]),
    "hcap": (1559909, ["0001193125-21-186946"]),
    "apxt": (1777921, ["0001193125-21-205267", "0001354457-21-000755", "0001193125-21-209872"]),
    "fcac": (1816233, ["0001354457-21-000754", "0001213900-21-035363", "0001213900-21-036180"]),
    "tlnd": (1668105, ["0001354457-21-000880", "0001104659-21-097973"]),
}


def fetch(url):
    request = Request(url, headers={"User-Agent": "Quant public historic filing audit contact.invalid"})
    with urlopen(request, timeout=18) as response:
        data = response.read()
        status = response.status
    return data, {"url": url, "http_status": status, "response_bytes": len(data),
                  "response_sha256": sha256(data).hexdigest()}


def finra(spec):
    (facility, day), symbols = spec
    name = f"{facility}shvol{day}"
    data, provenance = fetch(f"https://cdn.finra.org/equity/regsho/daily/{name}.txt")
    header, *body, trailer = data.decode("ascii").splitlines()
    if (header != "Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market"
            or int(trailer) != len(body)):
        raise ValueError(f"Invalid FINRA layout {name}")
    matches = {}
    for line in body:
        traded, symbol, short, exempt, total, market = line.split("|")
        if traded != day:
            raise ValueError(f"Wrong trading date {name}: {traded}")
        if symbol in symbols:
            if symbol in matches or not 0 <= int(exempt) <= int(short) <= int(total):
                raise ValueError(f"Invalid/duplicate FINRA row: {line}")
            matches[symbol] = {
                "raw_row": line, "total_executed_volume_reported": int(total), "short_volume": int(short),
                "short_exempt_volume": int(exempt), "market": market,
            }
    return name, {**provenance, "trade_day": day, "facility_file": facility, "file_rows": len(body),
                  "queries": {symbol: matches.get(symbol) for symbol in symbols}}


def edgar(spec):
    name, (cik, accessions) = spec
    data, provenance = fetch(f"https://data.sec.gov/submissions/CIK{cik:010d}.json")
    recent = json.loads(data)["filings"]["recent"]
    records = {}
    for accession in accessions:
        index = recent["accessionNumber"].index(accession)
        records[accession] = {field: recent[field][index] for field in
                              ("filingDate", "reportDate", "acceptanceDateTime", "form", "primaryDocument")}
    return name, {**provenance, "cik": cik, "filings": records}


def main():
    with ThreadPoolExecutor(max_workers=4) as pool:
        volumes = dict(pool.map(finra, FINRA.items()))
        filings = dict(pool.map(edgar, EDGAR.items()))
    doc = {"finra_description": "Public normal-session aggregates; no time, opening price or account events.",
           "sec_description": "EDGAR acceptance timestamps only; no merger effective time inferred.",
           "finra": volumes, "edgar": filings}
    output = HERE / "public_capture.json"
    output.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
    print(f"Captured {len(volumes)} FINRA files and {sum(len(x['filings']) for x in filings.values())} SEC filings.")


if __name__ == "__main__":
    main()
