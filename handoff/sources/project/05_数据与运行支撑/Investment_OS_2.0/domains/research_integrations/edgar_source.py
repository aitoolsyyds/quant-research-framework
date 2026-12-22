"""Read back public filing evidence for the reviewed issuers."""

from datetime import date, datetime, timezone
from hashlib import sha256
import json
from os import fstat
import re


ISSUERS = {"MARA": 1507605, "MSFT": 789019, "WMT": 104169}
BALANCE_CONCEPTS = (
    "Assets", "Liabilities", "CashAndCashEquivalentsAtCarryingValue", "StockholdersEquity",
)
CASH_FLOW_CONCEPTS = ("NetCashProvidedByUsedInOperatingActivities", "PaymentsToAcquirePropertyPlantAndEquipment")
ACCESSION = re.compile(r"[0-9]{10}-[0-9]{2}-[0-9]{6}")
FORMS = {"8-K", "8-K/A", "10-Q", "10-Q/A", "10-K", "10-K/A"}


def source_urls(cik):
    return {"submissions": f"https://data.sec.gov/submissions/CIK{cik:010}.json",
            "companyfacts": f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010}.json"}


def read_source(work, name, url, cik):
    file = work / f"{name}.json"
    with file.open("rb") as snapshot:
        raw = snapshot.read()
        saved_at = datetime.fromtimestamp(fstat(snapshot.fileno()).st_mtime, timezone.utc)
    source = json.loads(raw)
    if int(source["cik"]) != cik:
        raise ValueError("SEC_CIK_MISMATCH")
    return source, {"url": url, "bytes": len(raw), "sha256": sha256(raw).hexdigest(),
                    "local_received_at": saved_at.isoformat()}


def filing_rows(submissions, cutoff, cik):
    records = submissions["filings"]["recent"]
    filings = []
    earliest = None
    fields = ("accessionNumber", "form", "filingDate", "reportDate", "acceptanceDateTime", "primaryDocument")
    for accession, form, filed_on, period_end, accepted, main in zip(
            *(records[field] for field in fields), strict=True):
        available_at = datetime.fromisoformat(accepted)
        if available_at.utcoffset() is None:
            raise ValueError("SEC_UNZONED_ACCEPTANCE_TIME")
        earliest = min(earliest, available_at) if earliest else available_at
        if form not in FORMS or available_at > cutoff:
            continue
        if not ACCESSION.fullmatch(accession) or not re.fullmatch(r"[a-zA-Z0-9_.-]+", main):
            raise ValueError("SEC_INVALID_FILING_LOCATOR")
        url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{main}"
        filings.append({"accession": accession, "form": form, "filed_on": filed_on,
                        "period_end": period_end, "sec_accepted_at": available_at.isoformat(), "url": url})
    if earliest is None or cutoff < earliest:
        raise ValueError("SEC_CUTOFF_OUTSIDE_RECENT_INDEX")
    filings.sort(key=lambda row: (datetime.fromisoformat(row["sec_accepted_at"]), row["accession"]), reverse=True)
    events = [row for row in filings if row["form"].startswith("8-K")]
    statements = [row for row in filings if not row["form"].startswith("8-K")]
    annual = max((row for row in statements if row["form"] in {"10-K", "10-K/A"} and row["period_end"]),
                 key=lambda row: (row["period_end"], row["sec_accepted_at"]), default=None)
    return events[:4], statements[:4], annual


def raw_balance_facts(source, statements):
    facts = []
    gaap = source["facts"]["us-gaap"]
    for statement in statements:
        accession, period_end = statement["accession"], statement["period_end"]
        for name in BALANCE_CONCEPTS:
            rows = gaap.get(name, {}).get("units", {}).get("USD", [])
            values = {row["val"] for row in rows if row["accn"] == accession
                      and row["end"] == period_end and row["filed"] == statement["filed_on"]
                      and row["form"] == statement["form"] and not row.get("start")}
            if len(values) > 1:
                raise ValueError("SEC_CONFLICTING_BALANCE_VALUES")
            if values:
                facts.append({"accession": accession, "period_end": period_end, "unit": "USD",
                              "concept": name, "value": values.pop()})
    return facts


def annual_cash_flow(source, filing, *, known_at_cutoff):
    if filing is None:
        return None
    facts = []
    gaap = source["facts"]["us-gaap"]
    end = filing["period_end"]
    for concept in CASH_FLOW_CONCEPTS:
        values = set()
        for row in gaap.get(concept, {}).get("units", {}).get("USD", []):
            if (row["accn"], row["end"], row["filed"], row["form"]) != (
                    filing["accession"], end, filing["filed_on"], filing["form"]) or not row.get("start"):
                continue
            duration = (date.fromisoformat(end) - date.fromisoformat(row["start"])).days + 1
            if 350 <= duration <= 380:
                values.add((row["start"], row["val"]))
        if len(values) > 1:
            raise ValueError("SEC_CONFLICTING_ANNUAL_CASH_FLOW_VALUES")
        if values:
            start, value = values.pop()
            facts.append({"concept": concept, "accession": filing["accession"], "period_start": start,
                          "period_end": end, "unit": "USD", "value": value})
    result = {"filing": filing, "facts": facts, "operating_cash_less_ppe_usd": None, "known_at_cutoff": known_at_cutoff}
    if len(facts) != len(CASH_FLOW_CONCEPTS):
        return {**result, "status": "missing_standard_facts"}
    operating, spending = facts
    if operating["period_start"] != spending["period_start"] or spending["value"] < 0:
        return {**result, "status": "incompatible_cash_flow_facts"}
    return {**result, "status": "complete", "operating_cash_less_ppe_usd": operating["value"] - spending["value"]}


def source_result(work, params):
    symbol = params.get("symbol", "MARA")
    cik = ISSUERS[symbol]
    urls = source_urls(cik)
    submissions, filing_receipt = read_source(work, "submissions", urls["submissions"], cik)
    companyfacts, facts_receipt = read_source(work, "companyfacts", urls["companyfacts"], cik)
    if symbol not in submissions.get("tickers", []):
        raise ValueError("SEC_TICKER_CIK_BINDING_CHANGED")
    received_at = max(filing_receipt["local_received_at"], facts_receipt["local_received_at"])
    latest_receipt = datetime.fromisoformat(received_at)
    cutoff = datetime.fromisoformat(params.get("as_of", received_at)).astimezone(timezone.utc)
    if cutoff > latest_receipt:
        raise ValueError("SEC_CUTOFF_AFTER_LOCAL_RECEIPT")
    events, statements, annual = filing_rows(submissions, cutoff, cik)
    return ({"cik": f"{cik:010}", "symbol": symbol, "issuer": submissions["name"], "as_of": cutoff.isoformat(),
             "local_received_at": received_at, "received_after_cutoff": latest_receipt > cutoff,
             "scope": "research_only", "execution_eligible": False, "events": events,
             "statements": statements, "balance_sheet": raw_balance_facts(companyfacts, statements),
             "annual_cash_flow": annual_cash_flow(companyfacts, annual, known_at_cutoff=latest_receipt <= cutoff),
             "sources": {"submissions": filing_receipt, "companyfacts": facts_receipt}}, companyfacts)
