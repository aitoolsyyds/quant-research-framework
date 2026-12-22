"""Archive bounded public documents used by the AMTX timing audit."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


HERE = Path(__file__).resolve().parent
SOURCES = {
    "issuer_wire.html": "https://www.globenewswire.com/news-release/2021/06/15/2247230/0/en/Aemetis-Selected-to-Join-Russell-3000-Index-on-June-28th.html",
    "issuer_8k.htm": "https://www.sec.gov/Archives/edgar/data/738214/000165495421006815/amtx_8k.htm",
    "issuer_8k_index.htm": "https://www.sec.gov/Archives/edgar/data/738214/000165495421006815/0001654954-21-006815-index.htm",
    "nasdaq_bulletin.html": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2021-42",
    "nasdaq_aggregate.html": "https://www.nasdaq.com/press-release/18th-consecutive-nasdaq-closing-cross-sets-record-for-number-of-shares-traded-during",
    "ftse_lockdown.pdf": "https://research.ftserussell.com/products/index-notices/home/getnotice?id=2599440",
    "ftse_correction.pdf": "https://research.ftserussell.com/products/index-notices/home/getnotice?id=2600634",
    "ftse_original_final.pdf": "https://content.ftserussell.com/sites/default/files/ru3000_membershiplist_20210628.pdf",
    "lseg_final_guess.pdf": "https://www.lseg.com/content/dam/ftse-russell/en_us/documents/other/ru3000-membershiplist-20210628.pdf",
    "ftse_final_web_archive.pdf": "https://web.archive.org/web/20210707id_/https://content.ftserussell.com/sites/default/files/ru3000_membershiplist_20210628.pdf",
}


def get(source, directory):
    name, url = source
    start = datetime.now(timezone.utc).isoformat()
    result = {"url": url, "requested_at": start}
    try:
        response = urlopen(url, timeout=15)
    except HTTPError as error:
        response = error
    except (URLError, OSError) as error:
        return name, {**result, "http_status": None, "error": str(error), "saved": False}
    with response:
        content = response.read(2_000_001)
        assert len(content) <= 2_000_000
        kind = response.headers.get_content_type()
        pdf = content.startswith(b"%PDF-")
        saved = response.status == 200 and (pdf if name.endswith(".pdf") else kind in {"text/html", "application/xhtml+xml"})
        if saved:
            (directory / name).write_bytes(content)
        return name, {**result, "resolved_url": response.geturl(), "http_status": response.status,
                      "observed_at": datetime.now(timezone.utc).isoformat(), "bytes": len(content),
                      "content_type": kind, "sha256": sha256(content).hexdigest(), "saved": saved}


if __name__ == "__main__":
    folder = HERE / "public"
    folder.mkdir()
    with ThreadPoolExecutor(5) as executor:
        evidence = dict(executor.map(lambda row: get(row, folder), SOURCES.items()))
    (HERE / "public_capture.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print({name: (row["http_status"], row["saved"]) for name, row in evidence.items()})
