"""Read public documentation and Parquet footers only. Never read panel values."""
import concurrent.futures
import hashlib
import io
import json
import struct
import time
from pathlib import Path
from urllib.parse import quote

import pyarrow.parquet as pq
import requests

ROOT = Path(__file__).resolve().parent
EVIDENCE = ROOT / "evidence"
EVIDENCE.mkdir(exist_ok=True)
HF = "https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/Data-Release-2026.10/"
SOURCES = {
    "openap_readme.md": "https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/main/README.md",
    "openap_release.md": HF + quote("Release Notes 2026.10.md"),
    "openap_signals.csv": HF + "SignalDoc.csv",
    "PredictorSummary.xlsx": HF + quote("Portfolios/Full Sets OP/PredictorSummary.xlsx", safe="/"),
    "PlaceboSummary.xlsx": HF + quote("Portfolios/Full Sets OP/PlaceboSummary.xlsx", safe="/"),
    "jkp_details.xlsx": "https://raw.githubusercontent.com/bkelly-lab/jkp-data/main/src/jkp/data/resources/factor_details.xlsx",
    "jkp_documentation.tex": "https://raw.githubusercontent.com/bkelly-lab/jkp-data/main/documentation/documentation.tex",
    "jkp_data.html": "https://jkpfactors.com/data",
    "jkp_wrds.html": "https://jkpfactors.com/jkp-wrds-guide",
    "jkp_availability.json": "https://data.jkpfactors.com/public/availability.json",
    "talib_functions.html": "https://ta-lib.org/functions/",
    "qlib_loader.py.txt": "https://raw.githubusercontent.com/microsoft/qlib/main/qlib/contrib/data/loader.py",
    "openap_panel_tree.json": "https://huggingface.co/api/datasets/OpenSourceAP/CrossSection/tree/Data-Release-2026.10/Firm%20Level%20Characteristics?limit=100",
}


def fetch_bounded(url, limit=2_000_000, headers=None):
    with requests.get(url, headers=headers, timeout=45, stream=True) as r:
        r.raise_for_status()
        if int(r.headers.get("Content-Length", "0")) > limit:
            raise ValueError("Response exceeds metadata byte limit")
        chunks = []
        size = 0
        for chunk in r.iter_content(65536):
            size += len(chunk)
            if size > limit:
                raise ValueError("Metadata byte cap exceeded")
            chunks.append(chunk)
        return b"".join(chunks), r.status_code, dict(r.headers)


def collect(name, url):
    try:
        body, status, headers = fetch_bounded(url)
        (EVIDENCE / name).write_bytes(body)
        return name, {"url": url, "http_status": status, "bytes": len(body),
                      "sha256": hashlib.sha256(body).hexdigest(), "etag": headers.get("ETag"),
                      "kind": "public_documentation_or_directory"}
    except Exception as e:
        return name, {"url": url, "status": "UNVERIFIED_FETCH_FAILED", "error": str(e)}


def footer_only(filename):
    url = HF + quote(filename, safe="/")
    # Require HTTP 206. An ignored range must never download the history panel.
    def ranged(start, end, maxbytes):
        with requests.get(url + "?metadata_range=" + str(start),
                          headers={"Range": f"bytes={start}-{end}"},
                          timeout=45, stream=True) as r:
            if r.status_code != 206:
                raise ValueError(f"Range refused: {r.status_code}; panel body not read")
            cr = r.headers.get("Content-Range", "")
            if not cr.startswith(f"bytes {start}-"):
                raise ValueError("Unexpected Content-Range")
            content = r.raw.read(maxbytes + 1)
            if len(content) > maxbytes:
                raise ValueError("Footer byte cap exceeded")
            return content, cr

    # Obtain file size from a tiny directory manifest, never a panel GET.
    tree = json.loads((EVIDENCE / "openap_panel_tree.json").read_text())
    entry = next(x for x in tree if x["path"] == filename)
    size = entry["size"]
    tail, cr = ranged(size - 8, size - 1, 8)
    if tail[-4:] != b"PAR1":
        raise ValueError("Invalid Parquet footer magic")
    length = struct.unpack("<I", tail[:4])[0]
    if length > 5_000_000:
        raise ValueError("Footer larger than research metadata budget")
    foot, cr2 = ranged(size - 8 - length, size - 9, length)
    # PyArrow reads schema from the footer; no row group or value page is fetched.
    synthetic = b"PAR1" + foot + tail
    md = pq.read_metadata(io.BytesIO(synthetic))
    record = {"url": url, "file_bytes": size, "received_bytes": len(foot) + 8,
              "footer_sha256": hashlib.sha256(foot).hexdigest(),
              "content_ranges": [cr, cr2], "num_rows_metadata_only": md.num_rows,
              "columns": md.schema.names, "row_groups": md.num_row_groups,
              "panel_value_pages_read": False, "date_and_security_coverage_verified": False}
    (EVIDENCE / (Path(filename).stem + "_schema.json")).write_text(
        json.dumps(record, ensure_ascii=False, indent=2))
    return record


if __name__ == "__main__":
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        results = dict(pool.map(lambda kv: collect(*kv), SOURCES.items()))
    for filename in ["Firm Level Characteristics/Predictors.parquet", "Firm Level Characteristics/Placebos.parquet"]:
        key = Path(filename).stem + "_schema"
        try:
            results[key] = footer_only(filename)
        except Exception as e:
            results[key] = {"status": "UNVERIFIED_FOOTER_FAILED", "error": str(e),
                            "panel_value_pages_read": False}
    (ROOT / "FETCH_RECEIPTS.json").write_text(json.dumps({"checked_date": "2026-12-05 Australia/Melbourne",
        "scope": "documentation, directory and footer only; no factor calculations or historical value downloads",
        "sources": results}, ensure_ascii=False, indent=2))
    print(json.dumps({k: {a: b for a, b in v.items() if a in
        ["status", "bytes", "received_bytes", "row_groups", "error"]} for k, v in results.items()}, ensure_ascii=False, indent=2))
