"""Small real identifier and price probes, no credentials or unpickling."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parent


def request_once(label, url, *, payload=None, headers=None, cap=1024 * 1024):
    log = ROOT / "probe_requests.json"
    records = json.loads(log.read_text()) if log.exists() else []
    if any(x["label"] == label for x in records):
        return
    record = {"label": label, "url": url, "attempted_at_utc": datetime.now(timezone.utc).isoformat(),
              "method": "POST" if payload else "GET", "cap_bytes": cap, "status": "pending"}
    if payload:
        record["public_query"] = payload
        (ROOT / "evidence" / (label + ".request.json")).write_text(json.dumps(payload, indent=2) + "\n")
    try:
        args = {"User-Agent": "QuantResearch/0.2 public data feasibility study", **(headers or {})}
        data = json.dumps(payload).encode() if payload else None
        if payload:
            args["Content-Type"] = "application/json"
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=args), timeout=30) as response:
            body = response.read(cap)
            record.update(http_status=response.status, content_type=response.headers.get("Content-Type"),
                          content_range=response.headers.get("Content-Range"), final_url=response.url.split("?", 1)[0] if "Signature=" in response.url else response.url)
        path = ROOT / "evidence" / (label + ".raw")
        path.write_bytes(body)
        record.update(status="fetched_pending_semantic_check", path=str(path), bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    except Exception as error:
        record.update(status="failed", error=str(error), error_type=type(error).__name__)
        if isinstance(error, urllib.error.HTTPError):
            record["http_status"] = error.code
            body = error.read(4096)
            path = ROOT / "evidence" / (label + ".error.txt")
            path.write_bytes(body)
            record.update(error_body_path=str(path), error_body_sha256=hashlib.sha256(body).hexdigest())
    records.append(record)
    log.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({k:record[k] for k in ["label","status","bytes","http_status","error"] if k in record}), flush=True)


def main():
    jobs = [{"idType": "TICKER", "idValue": symbol, "exchCode": "US",
             "securityType2": "Common Stock", "includeUnlistedEquities": True}
            for symbol in ["MSFT", "BBBY", "BBBYQ"]]
    request_once("OpenFIGI_three_public_tickers", "https://api.openfigi.com/v3/mapping", payload=jobs)

    info = json.loads((ROOT / "evidence/FINSABER_V1_info.json").read_text())
    assert info["cardData"]["license"] == "apache-2.0"
    filename = "data/price/all_sp500_prices_2000_2024_delisted_include.csv"
    assert filename in {x["rfilename"] for x in info["siblings"]}
    url = f"https://huggingface.co/datasets/finsaber-team/FINSABER-reproduce/resolve/{info['sha']}/{filename}"
    request_once("FINSABER_V1_price_prefix", url, headers={"Range": "bytes=0-262143"}, cap=262144)


if __name__ == "__main__":
    main()
