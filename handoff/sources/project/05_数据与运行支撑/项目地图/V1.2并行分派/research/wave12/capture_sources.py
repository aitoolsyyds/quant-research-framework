"""Read public research sources without credentials and freeze receipts."""
from concurrent.futures import ThreadPoolExecutor
from html import unescape
import re
from urllib.error import HTTPError
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
SOURCES = {
    "issuer_8k.pdf": "https://investors.zoom.us/static-files/d4bd42ef-b950-47ba-8223-66ec3bf092be",
    "issuer_wire.html": ("https://www.globenewswire.com/news-release/2023/08/21/2729015/0/en/"
                         "Zoom-Video-Communications-Reports-Financial-Results-for-the-Second-Quarter-of-Fiscal-Year-2024.html"),
    "preview_metadata": "https://www.thestreet.com/investing/stocks/zoom-video-earnings-on-deck-as-pandemic-era-star-looks-to-ai-boost",
}


def received():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def fetch(item):
    key, url = item
    try:
        response = urlopen(Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=16)
    except HTTPError as error:
        return key, None, {"status": error.code, "requested_url": url, "final_url": error.url,
                           "captured_at": received(), "error": error.reason}
    with response:
        raw = response.read(4 * 1024 * 1024 + 1)
        if len(raw) > 4 * 1024 * 1024 or response.status != 200:
            raise ValueError(f"{key} unexpected size or response status")
        receipt = dict(status=response.status, requested_url=url, final_url=response.url,
                       captured_at=received(), sha256=sha256(raw).hexdigest(), bytes=len(raw))
    return key, raw, receipt


def main():
    target = HERE / "sources"
    target.mkdir(exist_ok=True)
    if (target / "manifest.json").exists():
        raise ValueError("Existing frozen source receipt")
    with ThreadPoolExecutor(max_workers=3) as workers:
        fetched = list(workers.map(fetch, SOURCES.items()))
    records = {}
    for key, raw, record in fetched:
        if raw is None:
            records[key] = record
        elif key == "preview_metadata":
            page = unescape(raw.decode())
            published = sorted(set(re.findall(r'"datePublished"\s*:\s*"([^"]+)"', page)))
            modified = sorted(set(re.findall(r'"dateModified"\s*:\s*"([^"]+)"', page)))
            checks = {phrase: phrase in page for phrase in ("$1.05 per share", "10:47 AM EDT")}
            records[key] = {**record, "published_values": published, "modified_values": modified,
                            "public_field_checks": checks, "full_text_retained": False}
        else:
            (target / key).write_bytes(raw)
            records[key] = {**record, "local_file": key}
    (target / "manifest.json").write_text(json.dumps(records, indent=2, ensure_ascii=False) + "\n")
    print({key: row["status"] for key, row in records.items()})


if __name__ == "__main__":
    main()
