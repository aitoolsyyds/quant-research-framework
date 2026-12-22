"""Read official public catalogues/status and exact public sample URL headers only."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urljoin
from urllib.request import Request, urlopen
import json
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "wave34"), str(HERE.parent / "wave22")]
from probe_nasdaq import query
from capture_public import get, Page

EXCHANGE = "https://emi.nasdaq.com/ITCH/"
LISTS = [EXCHANGE + suffix for suffix in (
    "", "Nasdaq%20ITCH/", "Nasdaq%20BX%20ITCH/", "Nasdaq%20PSX%20ITCH/",
    "Nasdaq%20ITCH/NOII/", "Nasdaq%20ITCH/FEB%202022%20Files/")]
DAYS = ("20210104", "20210201")
MARKET = "https://www.nasdaqtrader.com/TraderNews.aspx?id=dtn2020-08"
KIBOT_CATALOGUE = "https://www.kibot.com/historical-data/all-stocks-tick-and-bid-ask-data-p2.html"
KIBOT_ACCESS = "https://www.kibot.com/api/api-access.html"
DO_NOT_USE_FOR_TRADE = {"ICCH", "HVBC"}


def listed_date_codes(filename):
    codes = set()
    for item in re.findall(r"(?<!\d)(?:\d{8}|\d{6})(?!\d)", filename):
        formats = ("%Y%m%d", "%m%d%Y") if len(item) == 8 else ("%m%d%y",)
        for fmt in formats:
            try:
                day = datetime.strptime(item, fmt)
            except ValueError:
                continue
            if 1990 <= day.year <= 2030:
                codes.add(day.strftime("%Y%m%d"))
    return sorted(codes)


def public_list(url):
    h, raw = get(url)
    page = Page(raw.decode(errors="replace"))
    paths = [unquote(p) for p in page.links if p.startswith("/ITCH/")]
    filenames = [p.rsplit("/", 1)[-1] for p in paths if not p.endswith("/")]
    hits = {day: [name for name in filenames if day in listed_date_codes(name)] for day in DAYS}
    return {"request_url": url, "http": h, "listed_children": len(paths),
            "listed_basenames": filenames,
            "exact_target_date_filenames": hits,
            "available_2021_date_codes_from_visible_file_names": sorted({day for name in filenames
                 for day in listed_date_codes(name) if day.startswith("2021")})}


def public_head(entry):
    main = EXCHANGE + "Nasdaq%20ITCH/"
    url = urljoin(main, entry)
    result = {"request_url": url, "method": "HEAD", "response_body_read": 0}
    try:
        with urlopen(Request(url, method="HEAD", headers={"User-Agent": "Research public catalogue verification"}), timeout=12) as r:
            return result | {"status": r.status, "effective_url": r.geturl(),
                "content_type": r.headers.get("Content-Type"), "content_length": r.headers.get("Content-Length"),
                "last_modified": r.headers.get("Last-Modified")}
    except HTTPError as e:
        return result | {"status": e.code, "effective_url": e.geturl()}
    except (URLError, TimeoutError) as e:
        return result | {"status": None, "error": type(e).__name__ + ": " + str(e)}


def docs(url):
    http, raw = get(url)
    body = Page(raw.decode(errors="replace"))
    page_text = " ".join(x for x in body.text if x)
    references = ["historical", "NASDAQ", "Secured FTP", "access", "Daily TAQ", "last-sale",
                  "guest account", "ICCH", "HVBC", "Tick data"]
    proof = {}
    for phrase in references:
        first = page_text.lower().find(phrase.lower())
        if first >= 0:
            proof[phrase] = page_text[max(0, first-35):first+95]
    return {"url": url, "http": http, "indexed_terms": proof}


def tick_catalogue():
    from bs4 import BeautifulSoup
    h, raw = get(KIBOT_CATALOGUE)
    page = BeautifulSoup(raw, "html.parser")
    rows = {}
    for tr in page.select("tr"):
        cols = [cell.get_text(" ", strip=True) for cell in tr.find_all("td", recursive=False)]
        if cols and cols[0] in DO_NOT_USE_FOR_TRADE:
            rows[cols[0]] = {"raw_display_columns": cols, "links_on_public_catalogue_row":
                            [a.get("href") for a in tr.find_all("a", href=True)]}
    return {"source": KIBOT_CATALOGUE, "http": h, "target_catalogue_rows": rows,
            "license_boundary": "Public catalogue listing only. No tick data retrieved or scope granted by this result."}


def databento_public_directory(day):
    url = f"https://sample-pcaps-dl.databento.com/xnas/{day}/"
    h, raw = get(url)
    page = Page(raw.decode(errors="replace"))
    return {"target_date": day, "url": url, "http": h, "listed_public_sample_links": [
            link for link in page.links if day in link and ".pcap" in link],
            "sample_payload_read": False}


def main():
    names = ["01302020.NASDAQ_ITCH50.gz", "S071321-v50.txt.gz"]
    for d in ("01042021", "02012021"):
        names += [d + ".NASDAQ_ITCH50.gz", "S" + d[:4] + d[-2:] + "-v50.txt.gz"]
    scope_docs = [MARKET, KIBOT_ACCESS, "https://www.nyse.com/data-products/catalog/daily-taq/",
                  "https://www.utpplan.com/technical", "https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data",
                  "https://www.nasdaqtrader.com/trader.aspx?id=openclose"]
    with ThreadPoolExecutor(max_workers=5) as pool:
        heads = list(pool.map(public_head, names))
        dirs = list(pool.map(public_list, LISTS))
        routing = list(pool.map(docs, scope_docs))
        rss = list(pool.map(query, [(k, d) for d in DAYS for k in ("haltdate", "resumedate")]))
        kibot = tick_catalogue()
        databento = list(pool.map(databento_public_directory, (*DAYS, "20230822")))
    filtered_rss = [{**item, "target_matches": [r for r in item.get("target_matches", [])
                      if r["IssueSymbol"] == ("ICCH" if item["date"] == "20210201" else "HVBC")]} for item in rss]
    result = {"observed_at": datetime.now(timezone.utc).isoformat(), "public_itch_indexes": dirs,
              "public_sample_head_checks": heads, "official_status_rss": filtered_rss, "public_source_product_routes": routing,
              "kibot_public_tick_catalogue": kibot, "databento_public_pcap_index": databento,
              "scope_notes": "Catalogue, sample metadata and exact scoped halt/RSS checks. Unsupported date or plan does not imply absent opening event. No intraday feed payload downloaded."}
    (HERE / "PUBLIC_ACCESS_READBACK.json").write_text(json.dumps(result, indent=2, ensure_ascii=False)+"\n")


if __name__ == "__main__":
    main()
