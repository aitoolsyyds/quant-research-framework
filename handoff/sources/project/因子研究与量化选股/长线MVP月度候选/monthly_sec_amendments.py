"""Check exact SEC amendments already reviewed for a non-statement change."""

from datetime import datetime
from hashlib import sha256
import json
from zipfile import ZipFile

from bs4 import BeautifulSoup

from fiscal_clock import NY
from november_amendment_trial import REVIEWED
from november_business_costs import AMENDMENTS

SCOPES = {
    **REVIEWED,
    **{accession: (ticker.lower(), *markers) for ticker, by_accession in AMENDMENTS.items()
       for accession, markers in by_accession.items()},
    "0001517413-26-000357": ("fsly", "controls and procedures",
                            "does not amend, update or change any other items or disclosures"),
    "0001628280-26-029413": ("uctt", "no changes have been made to the financial statements"),
}
BUNDLE = "已核修订原件.zip"


def read_scopes(path):
    """A matching accession and the actual public filing text are both required."""
    results = {}
    with ZipFile(path) as book:
        entries = json.loads(book.read("manifest.json"))
        if len(book.namelist()) != len(entries) + 1:
            raise ValueError("Unexpected amendment archive contents")
        for record in entries:
            accession = record["amendment"]
            expected = SCOPES.get(accession)
            cik = record["cik"]
            if (accession in results or expected is None or expected[0] != record["ticker"].casefold()
                    or not record["source"].startswith(
                        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/")):
                raise ValueError(f"Amendment lacks an exact documented scope: {accession}")
            raw = book.read(f"{accession}.html")
            if sha256(raw).hexdigest() != record["sha256"]:
                raise ValueError(f"Amendment original changed: {accession}")
            text = BeautifulSoup(raw, "html.parser").get_text(" ", strip=True)
            text = " ".join(text.replace("\u200b", "").casefold().split())
            if not all(marker in text for marker in expected[1:]):
                raise ValueError(f"Public explanation differs from reviewed scope: {accession}")
            results[accession] = record
    return results


def financial_filings(filings, cik, ticker, scopes, cutoff):
    """Retain unknown amendments and the base observation for each proven exception."""
    if not scopes:
        return filings
    chosen = set()
    for accession, record in scopes.items():
        if accession not in filings or (record["cik"], record["ticker"]) != (cik, ticker):
            continue
        form, period, filed, accepted = filings[accession]
        if accepted > cutoff or filed >= cutoff.astimezone(NY).date().isoformat():
            continue
        original = filings.get(record["original"])
        if (original is None or not form.endswith("/A") or period != record["period"]
                or form != record["form"] or accepted != datetime.fromisoformat(record["accepted_utc"])
                or original[0].removesuffix("/A") != form.removesuffix("/A")
                or original[1] != period or original[3] >= accepted):
            raise ValueError(f"Reviewed amendment and filing catalog disagree: {accession}")
        chosen.add(accession)
    return {a: f for a, f in filings.items() if a not in chosen}
