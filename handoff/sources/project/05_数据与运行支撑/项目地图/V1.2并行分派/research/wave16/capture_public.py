"""Read bounded public issuer and provider material without credentials."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
SOURCES = {
    "issuer_index.html": "https://aemetis.com/aemetis-selected-to-join-russell-3000-index-on-june-28th/",
    "issuer_alternative.html": ("https://aemetis.com/aemetis-and-koch-project-solutions-select-worley-to-provide-"
                                "engineering-for-carbon-zero-1-renewable-jet-and-diesel-production-plant/"),
    "issuer_later.html": "https://aemetis.com/aemetis-inc-reports-second-quarter-2021-financial-results/",
    "provider_schedule.pdf": ("https://www.lseg.com/content/dam/lseg/en_us/documents/media-centre/press-releases/"
                              "2021/ftse_russell_begins_33rd_annual_russell_us_indexes_reconstitution_june_4_2021.pdf"),
    "exchange_schedule.pdf": "https://www.nyse.com/publicdocs/nyse/notifications/trader-update/110000361253/Russell_%20Contingencies_2021.pdf",
}
LIMIT = 2*1024*1024


def stamp():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def capture(name, url):
    try:
        request = Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urlopen(request, timeout=15) as reply:
            raw = reply.read(LIMIT+1)
            result = {"url": url, "http_status": reply.status, "observed_at": stamp(), "final_url": reply.url}
    except URLError as error:
        return {"url": url, "http_status": getattr(error, "code", None),
                "observed_at": stamp(), "result": str(error)}
    if len(raw) > LIMIT or (name.endswith(".pdf") and not raw.startswith(b"%PDF")):
        return {**result,"result":"Unexpected response; payload discarded"}
    (HERE / name).write_bytes(raw)
    return {**result,"bytes":len(raw),"sha256":sha256(raw).hexdigest(),"local_file":name}


def main():
    manifest = HERE/"public_capture.json"
    if manifest.exists():
        raise ValueError("Capture receipt is frozen")
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda item: capture(*item), SOURCES.items()))
    summary = dict(zip(SOURCES,results))
    manifest.write_text(json.dumps(summary,indent=2)+"\n")
    print({name:v["http_status"] for name,v in summary.items()})


if __name__ == "__main__":
    main()
