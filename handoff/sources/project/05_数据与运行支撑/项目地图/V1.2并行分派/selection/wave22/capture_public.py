"""Read only public, bounded daily trading summaries and catalogue directories."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
from html import unescape
from html.parser import HTMLParser
import json
from pathlib import Path
import re
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import time


HERE = Path(__file__).resolve().parent
DAYS = ("20210104", "20210201", "20210301", "20210401")
SYMBOLS = ("HVBC", "IBAL", "ICCH", "NGHC", "BMCH", "PARF", "PAICU", "REVBU", "CRSAU", "LVOXU",
           "MFCO", "DCOM", "BDGE", "INAQU", "MCACU", "AMCIU", "VINCU", "TMTSU", "ACIA", "CPAH")
NYSE = ("NYSEshvol", "ARCAshvol", "Amexshvol", "Nationalshvol", "Chicagoshvol")
NASDAQ = ("NSDQshvol", "NQBXshvol", "NPSXshvol")
LIMIT = 2_000_000


class Page(HTMLParser):
    def __init__(self, raw):
        super().__init__()
        self.links, self.text = [], []
        self.feed(raw)

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.links.extend(unescape(value) for key, value in attrs if key == "href" and value)

    def handle_data(self, data):
        self.text.append(data.strip())


def get(url):
    attempts = []
    for retry in range(2):
        try:
            with urlopen(Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; research verification)"}),
                         timeout=12) as response:
                raw = response.read(LIMIT + 1)
                receipt = {
                    "status": response.status, "effective_url": response.geturl(),
                    "server_last_modified": response.headers.get("Last-Modified"),
                    "content_type": response.headers.get("Content-Type"),
                    "origin_body_sha256": sha256(raw).hexdigest() if len(raw) <= LIMIT else None,
                    "body_bytes_read": len(raw), "attempts": attempts + [str(response.status)],
                }
                return receipt, raw if len(raw) <= LIMIT else b""
        except HTTPError as error:
            attempts.append(str(error.code))
            if error.code not in (429, 500, 502, 503, 504):
                return {"status": error.code, "attempts": attempts}, b""
        except (URLError, TimeoutError) as error:
            attempts.append(type(error).__name__)
        if retry == 0:
            time.sleep(0.9)
    return {"status": int(attempts[-1]) if attempts[-1].isdigit() else None, "attempts": attempts}, b""


def volume(job):
    family, facility, day, url = job
    receipt, raw = get(url)
    result = dict(receipt, family=family, facility=facility, date=day, url=url, validated_data_file=False, rows={})
    if not raw:
        return result
    lines = raw.decode("utf-8", errors="replace").strip().splitlines()
    if not lines:
        return result
    header = [part.strip() for part in lines[0].split("|")]
    norm = [re.sub(r"\W", "", part).lower() for part in header]
    if not set(("date", "symbol", "totalvolume")).issubset(norm):
        result["failure"] = f"NOT_A_VOLUME_REPORT:{lines[0][:120]}"
        return result
    date_i, symbol_i, volume_i = (norm.index(k) for k in ("date", "symbol", "totalvolume"))
    count = 0
    for line in lines[1:]:
        cells = line.split("|")
        if len(cells) < len(header) or cells[date_i] != day:
            continue
        count += 1
        symbol = cells[symbol_i]
        if symbol not in SYMBOLS:
            continue
        if symbol in result["rows"]:
            raise ValueError((family, day, symbol, "duplicate volume result"))
        result["rows"][symbol] = {"total_volume_given_file_scope": int(cells[volume_i]), "raw_row": line}
    result.update(validated_data_file=True, header=header, same_date_data_rows=count)
    return result


def directory(url):
    receipt, raw = get(url)
    page = Page(raw.decode("utf-8", errors="replace"))
    paths = page.links
    candidates = {day:[name for name in paths if day in name or day[4:] + day[:4] in name
                        or "S" + day[4:] + day[2:4] in name] for day in DAYS}
    return dict(receipt, url=url, public_links=len(paths), matching_target_date_links=candidates,
                matching_files_downloaded=False)


def catalogue(symbol):
    url = f"https://stockdataarchive.com/stocks/{symbol.lower()}/"
    receipt, raw = get(url)
    page = Page(raw.decode("utf-8", errors="replace"))
    visible = [s for s in page.text if s]
    named_period = [s for s in visible if (re.search(r"20[012]\d-\d\d-\d\d", s) and len(s) < 180)
                    or ("trading days on file" in s and len(s)<700)
                    or ("first day" in s.lower() and len(s)<80)]
    return dict(receipt,url=url,symbol=symbol, visible_date_or_coverage_fragments=named_period[:26])


def main():
    jobs = []
    for day in DAYS:
        for market in ("CNMS", "FORF"):
            jobs.append(("FINRA", market, day, f"https://cdn.finra.org/equity/regsho/daily/{market}shvol{day}.txt"))
        for market in NYSE:
            jobs.append(("NYSE", market, day,
                        f"https://ftp.nyse.com/ShortData/{market}/{market}2021/{market}{day[:6]}/{market}{day}.txt"))
        for market in NASDAQ:
            jobs.append(("Nasdaq_public_HTTP_probe", market, day,
                        f"https://www.nasdaqtrader.com/dynamic/symdir/shtrades/{market}{day}.txt"))
    urls = [f"https://emi.nasdaq.com/ITCH/Nasdaq%20{name}ITCH/" for name in ("", "BX%20", "PSX%20")]
    with ThreadPoolExecutor(max_workers=8) as pool:
        outputs = list(pool.map(volume, jobs))
        catalogues = list(pool.map(catalogue, SYMBOLS))
        directories = list(pool.map(directory, urls))
    data = {"collected_at": datetime.now(timezone.utc).isoformat(), "volumes": outputs,
            "catalogue_pages": catalogues, "directories": directories}
    (HERE / "public_capture.json").write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"daily_checked":len(outputs),"daily_numeric":sum(row["validated_data_file"] for row in outputs),
                      "catalogue_checked":len(catalogues), "public_itch_directories_checked":len(directories)}))


if __name__ == "__main__":
    main()
