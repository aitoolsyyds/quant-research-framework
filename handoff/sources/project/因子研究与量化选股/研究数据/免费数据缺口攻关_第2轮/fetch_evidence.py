"""Bounded new-path evidence collection. No retries, keys, accounts or mirrors."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parent
SOURCES = [
    ("SRAF_summaries", "https://sraf.nd.edu/sec-edgar-data/lm_10x_summaries/", "html", "author/university research-data description; verify actual fields before any dataset"),
    ("SRAF_misc", "https://sraf.nd.edu/data/", "html", "author/university public research-data catalog; not CRSP entitlement"),
    ("RiskBudgeting_README", "https://raw.githubusercontent.com/fz-cambridge/Risk-Budgeting-under-General-Risk-Measures-Replication-Package/main/README.md", "md", "official author reproduction README only; raw market data not requested"),
    ("RiskBudgeting_Zenodo", "https://zenodo.org/api/records/21872820", "json", "official archive metadata only; obey embargo/access conditions"),
    ("FINSABER_V2_card", "https://huggingface.co/datasets/finsaber-team/FINSABER-V2-Data/raw/main/README.md", "md", "official authors' data card only; determine upstream licensing before market files"),
    ("FINSABER_V1_card", "https://huggingface.co/datasets/finsaber-team/FINSABER-reproduce/raw/main/README.md", "md", "official authors' data card only; public availability not data permission"),
    ("WSZ_license_and_data", "https://wallstreetzine.com/open-data/", "html", "publisher's declared data license and download links to be inspected before data request")]

SOURCES += [
    ("OpenFIGI_terms", "https://www.openfigi.com/docs/terms-of-service", "html", "official public-domain dedication for FIGI identifiers; retain metadata caveats"),
    ("OpenFIGI_id_types", "https://api.openfigi.com/v3/mapping/values/idType", "json", "public unauthenticated supported input-ID list, no key or account"),
    ("OpenFIGI_schema", "https://api.openfigi.com/schema", "json", "official request/response schema; verify historical date/PERMNO capability"),
    ("FINSABER_V1_info", "https://huggingface.co/api/datasets/finsaber-team/FINSABER-reproduce", "json", "official dataset version and file metadata; no market-file acquisition yet"),
    ("WSZ_metadata", "https://wallstreetzine.com/data/wallstreetzine-returns.meta.json", "json", "publisher explicitly licenses published derived dataset CC BY4.0; inspect reproducibility metadata"),
    ("WSZ_returns", "https://wallstreetzine.com/data/wallstreetzine-returns.csv", "csv", "CC BY4.0 published derived returns; small 265KB file; not Yahoo raw prices or a historical eligibility universe")]

SOURCES += [
    ("WRDS_classroom_changes", "https://wrds-www.wharton.upenn.edu/classroom/sp500-introduction/over-time/", "html", "new official educational page; test unauthenticated actual response, not a subscription query or mirror; if login appears stop"),
    ("Author_panel_paper", "https://jstriaukas.github.io/files/papers/midas_ml_panel_inference.pdf", "pdf", "author-hosted published paper; appendix identifier table only, not a license to underlying financial datasets")]

SOURCES += [
    ("FINSABER_viewer_splits", "https://datasets-server.huggingface.co/splits?dataset=finsaber-team%2FFINSABER-reproduce", "json", "official HF dataset-viewer metadata for explicitly Apache-2.0 V1 dataset; determine config before small delisted-price probe")]


def fetch_sources(sources=SOURCES):
    log = ROOT / "request_manifest.json"
    records = json.loads(log.read_text()) if log.exists() else []
    old = {x["url"] for x in records}
    (ROOT / "evidence").mkdir(exist_ok=True)
    for label, url, suffix, purpose in sources:
        if url in old:
            continue
        record = {"source": label, "url": url, "purpose_and_license_boundary": purpose,
                  "attempted_at_utc": datetime.now(timezone.utc).isoformat(), "status": "pending"}
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "QuantResearch/0.2 (public data feasibility study)"})
            with urllib.request.urlopen(req, timeout=25) as response:
                payload = response.read(8 * 1024 * 1024 + 1)
                if len(payload) > 8 * 1024 * 1024:
                    raise ValueError("8MiB evidence cap exceeded; no bulk download")
                record.update(http_status=response.status, final_url=response.url.split("?", 1)[0] if "Signature=" in response.url else response.url, content_type=response.headers.get("Content-Type"))
            path = ROOT / "evidence" / (label + "." + suffix)
            path.write_bytes(payload)
            record.update(status="fetched_pending_semantic_check", path=str(path), bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())
        except Exception as error:
            record.update(status="failed", error_type=type(error).__name__, error=str(error))
            if isinstance(error, urllib.error.HTTPError):
                record["http_status"] = error.code
                body = error.read(4096)
                path = ROOT / "evidence" / (label + ".error.txt")
                path.write_bytes(body)
                record.update(error_body_path=str(path), error_body_sha256=hashlib.sha256(body).hexdigest())
        records.append(record)
        log.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({k:record[k] for k in ["source", "status", "bytes", "error"] if k in record}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    fetch_sources()
