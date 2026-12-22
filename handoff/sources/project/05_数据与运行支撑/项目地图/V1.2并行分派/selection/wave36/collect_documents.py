"""Read SEC cover tables and Nasdaq corporate-action notice rows from public primary sources."""
from concurrent.futures import ThreadPoolExecutor
import csv
from collections import defaultdict
from hashlib import sha256
import json
import re
from bs4 import BeautifulSoup
from collect_public import HERE, request

CUTS = {"202012": "2020-12-31T21:00:00Z", "202101": "2021-01-29T21:00:00Z", "202102": "2021-02-26T21:00:00Z"}
ALERTS = {
    "ARKO": "ECA2020-248", "ASLE": "ECA2020-247", "CERE": "ECA2020-198", "BFICQ": "ECA2020-242",
    "CLNN": "ECA2020-255", "CLVV": "ECA2020-245", "CURI": "ECA2020-185", "EOSE": "dtn2020-41",
    "FRMM": "ECA2020-207", "GCMG": "ECA2020-216", "GNOG": "ECA2020-254", "GOEVQ": "ECA2020-246",
    "LAZRQ": "ECA2020-232", "LSEA": "ECA2021-1", "OPEN": "dtn2020-48", "PAYA": "eca2020-57",
    "PCTTU": "ECA2021-39", "PRCH": "ECA2020-250", "RIDEQ": "ECA2020-195", "RVPH": "ECA2020-241",
    "SFTGQ": "ECA2020-184", "TLMD": "ECA2020-203", "TTCFQ": "ECA2020-186",
    "APXTU1": "ECA2021-126", "ACKIT": "ECA2022-228", "ACKIU": "ECA2022-228",
}


def clean(text):
    return re.sub(r"\s+", " ", text).strip()


def read_html(url):
    raw = request(url, 10_000_000)
    return sha256(raw).hexdigest(), BeautifulSoup(raw, "html.parser")


def sec_doc(item):
    cik, filing = item
    url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{filing['accessionNumber'].replace('-', '')}/{filing['primaryDocument']}"
    out = {"url": url, "cik": cik, **filing}
    try:
        digest, soup = read_html(url)
    except (OSError, ValueError) as error:
        return out | {"error": str(error)}
    rows = []
    for tr in soup.find_all("tr", limit=85):
        cells = [clean(c.get_text(" ", strip=True)) for c in tr.find_all(["td", "th"], recursive=False)]
        if cells and any(re.search(r"NASDAQ|NYSE|New York Stock Exchange|title of each class", c, re.I) for c in cells):
            rows.append([c for c in cells if c])
    registration = []
    for p in soup.find_all(["p", "div"], limit=220):
        line = clean(p.get_text(" ", strip=True))
        if 15 < len(line) < 1200 and re.search(r"(under the (trading )?symbols?|listed on (the |The )?Nasdaq|has approved.*listing|represented by a combination)", line, re.I):
            registration.append(line)
    return out | {"source_sha256": digest, "listing_table_rows": rows[:30],
                  "prospectus_class_statements": list(dict.fromkeys(registration))[:12]}


def nas_doc(symbol):
    eca_id = ALERTS[symbol]
    url = f"https://www.nasdaqtrader.com/TraderNews.aspx?id={eca_id}"
    try:
        digest, soup = read_html(url)
        header = soup.find(id="NewsHeader")
        if header is None:
            raise ValueError("NEWS_HEADER_MISSING")
        head = clean(header.get_text(" ", strip=True))
        lines = [clean(l) for l in header.parent.stripped_strings]
        if "Email Alert Subscriptions:" in lines:
            lines = lines[:lines.index("Email Alert Subscriptions:")]
        return symbol, {"url": url, "title": head, "source_sha256": digest, "notice_lines": lines}
    except (OSError, ValueError) as error:
        return symbol, {"url": url, "error": str(error)}


def main():
    raw = json.loads((HERE / "PUBLIC_SEC_FILINGS.json").read_bytes())
    with (HERE.parent / "wave35/WINDOW_CENSUS.csv").open() as f:
        scopes = defaultdict(list)
        for r in csv.DictReader(f):
            if r["security_id"] in raw["issuers"] and r["sec_13f_unit_cusip_corroboration"] == "True":
                scopes[r["security_id"]].append(r["score_month"])
    wanted = {}
    binding = {}
    for stable, periods in scopes.items():
        cik = raw["issuers"][stable]
        filings = raw["data"][cik]["rows"]
        pick = {}
        for period in periods:
            eligible = [f for f in filings if f["acceptanceDateTime"] < CUTS[period] and
                        f["form"] in {"10-Q", "10-K", "20-F", "424B4", "8-A12B"}]
            periodic = [f for f in eligible if f["form"] in {"10-Q", "10-K", "20-F"}]
            offering = [f for f in eligible if f["form"] == "424B4"]
            registration = [f for f in eligible if f["form"] == "8-A12B"]
            pick[period] = [f for f in (periodic[:1] + offering[:1] + registration[:1]) if f]
        successor = [f for f in filings if "2020-11-15" < f["filingDate"] <= "2021-03-31" and f["form"] in {"8-A12B", "25-NSE"}]
        key_lists = {p: [] for p in (*periods, "diagnostic_successor")}
        for p, sources in (pick | {"diagnostic_successor": successor[:3]}).items():
            for source in sources:
                key = source["accessionNumber"]
                key_lists[p].append(key)
                wanted[key] = (cik, source)
        binding[stable] = key_lists
    with ThreadPoolExecutor(max_workers=6) as pool:
        sec = dict(zip(wanted, pool.map(sec_doc, wanted.values()), strict=True))
        nas = dict(pool.map(nas_doc, ALERTS))
    (HERE / "PUBLIC_SOURCE_EXCERPTS.json").write_text(json.dumps(
        {"source_binding": binding, "SEC": sec, "NASDAQ": nas}, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
