"""Archive a bounded manifest of public SEC sources for offline replay."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent
LIMIT = 8_000_000
HOSTS = {"www.sec.gov", "data.sec.gov", "www.federalreserve.gov", "www.fdic.gov"}
USER_AGENT = "Quantitative history public archives research contact.invalid"


def fetch(item, header_only=False):
    name, url = item
    assert Path(name).name == name
    assert urlparse(url).scheme == "https" and urlparse(url).hostname in HOSTS
    started = datetime.now(timezone.utc)
    try:
        with urlopen(Request(url, headers={"User-Agent": USER_AGENT}), timeout=16) as reply:
            assert urlparse(reply.url).hostname in HOSTS
            body = reply.read(32_768 if header_only else LIMIT + 1)
            assert 0 < len(body) <= LIMIT
            if header_only:
                closing = b"</SEC-HEADER>"
                body = body[:body.index(closing) + len(closing)]
            entry = {
                "url": url, "final_url": reply.url, "status": reply.status,
                "content_type": reply.headers.get("Content-Type"), "bytes": len(body),
                "sha256": sha256(body).hexdigest(),
            }
        if header_only:
            entry["representation"] = "verbatim initial SEC submission bytes through inclusive </SEC-HEADER>, maximum response read: 32768"
        destination = HERE / "raw" / name
        if destination.exists():
            assert destination.read_bytes() == body, name
        else:
            destination.write_bytes(body)
    except (HTTPError, URLError, TimeoutError) as error:
        entry = {"url": url, "status": getattr(error, "code", None), "error": str(error)}
    return name, {**entry, "requested_at": started.isoformat(),
                  "observed_at": datetime.now(timezone.utc).isoformat()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest")
    parser.add_argument("receipt")
    parser.add_argument("--headers", action="store_true")
    args = parser.parse_args()
    assert all(Path(s).name == s for s in (args.manifest, args.receipt))
    manifest = json.loads((HERE / args.manifest).read_text())
    with ThreadPoolExecutor(max_workers=3) as workers:
        result = dict(workers.map(lambda item: fetch(item, args.headers), manifest.items()))
    (HERE / args.receipt).write_text(json.dumps(result, indent=2) + "\n")
    print(f"{sum(item['status'] == 200 for item in result.values())}/{len(result)} public archive responses HTTP 200")
