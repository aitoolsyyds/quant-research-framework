"""Collect public EDGAR acceptance timestamps for explicitly identified filings."""
from collections import defaultdict
from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
TARGETS = {
    "apha_exchange_removal": (1733418, "0001354457-21-000531"),
    "rnet_issuer_completion": (1162112, "0001193125-21-145409"),
    "rnet_exchange_removal": (1162112, "0001354457-21-000530"),
    "stnd_issuer_completion": (1492915, "0001104659-21-074290"),
    "stnd_exchange_removal": (1492915, "0001354457-21-000604"),
    "holuu_public_issuer_filing": (1814329, "0001213900-21-035098"),
    "holuu_exchange_removal": (1814329, "0001354457-21-000747"),
    "bpfh_purchaser_completion": (719739, "0000719739-21-000045"),
    "prah_issuer_completion": (1613859, "0001140361-21-023059"),
    "prah_exchange_removal": (1613859, "0001354457-21-000750"),
    "wtre_issuer_completion": (1601669, "0001601669-21-000048"),
    "wtre_exchange_removal": (1601669, "0001354457-21-000752"),
    "tlnd_tender_update": (1668105, "0001193125-21-228369"),
    "tlnd_issuer_initial_acceptance": (1668105, "0001104659-21-097973"),
    "tlnd_exchange_removal": (1668105, "0001354457-21-000880"),
    "tlnd_final_tender_results": (1668105, "0001193125-21-241320"),
    "tlnd_buyer_subsequent_acceptance": (1668105, "0000899243-21-032360"),
}


def capture():
    grouped = defaultdict(dict)
    for name, (cik, accession) in TARGETS.items():
        grouped[cik][accession] = name
    results, provenances = {}, {}
    for cik, filings in grouped.items():
        url = f"https://data.sec.gov/submissions/CIK{cik:010d}.json"
        with urlopen(Request(url,headers={"User-Agent":"Mozilla/5.0"}), timeout=15) as response:
            raw = response.read()
            provenances[str(cik)] = {
                "url":url, "status":response.status, "bytes":len(raw), "sha256":sha256(raw).hexdigest(),
            }
        recent = json.loads(raw)["filings"]["recent"]
        for accession, name in filings.items():
            index = recent["accessionNumber"].index(accession)
            row = {field: recent[field][index] for field in
                   ("accessionNumber","filingDate","reportDate","acceptanceDateTime","form","primaryDocument")}
            results[name] = {"cik":cik, **row}
    receipt = {"captured_at_utc":datetime.now(UTC).isoformat(timespec="seconds"),
               "provenances":provenances,"filing_acceptances":results}
    (HERE/"edgar_acceptance.json").write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+"\n")
    print(f"Captured {len(results)} public EDGAR filings across {len(provenances)} issuer submissions.")


if __name__ == "__main__":
    capture()
