"""Check public catalogs and Nasdaq identities for two July 2021 warrant opens."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent
TARGET = "2021-07-01"
ARCHIVE = "https://stockdataarchive.com"
EXCHANGE = "https://www.nasdaqtrader.com/TraderNews.aspx?id="
CASES = {
    "ASTRW": ("SHARADAR:633448", "04634X111", "HOLUW", "2021-07-01", "July 1, 2021", "ECA2021-123"),
    "TALKW": ("SHARADAR:633449", "87427V111", "HECCW", "2021-06-23", "June 23, 2021", "ECA2021-111"),
}
UPSTREAM_SHA = "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"
NASDAQ_SAMPLES = "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/"


def get(url, request_body=None):
    headers = {"User-Agent": "public-market-data-reference-check/1.0"}
    body = None
    if request_body is not None:
        body = json.dumps(request_body).encode()
        headers.update({"Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
    request = Request(url, data=body, headers=headers)
    try:
        with urlopen(request, timeout=15) as response:
            status, payload = response.status, response.read(1024 * 1024 + 1)
    except HTTPError as error:
        return {"url": url, "http_status": error.code}, b""
    if len(payload) > 1024 * 1024:
        raise ValueError(f"Response exceeds metadata limit: {url}")
    return {"url": url, "http_status": status, "bytes": len(payload), "sha256": sha256(payload).hexdigest()}, payload


def rpc(method, params):
    receipt, body = get(f"{ARCHIVE}/mcp", {
        "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
    })
    result = json.loads(body)["result"]
    if result.get("isError"):
        raise RuntimeError(f"Catalog tool failed: {params.get('name')}")
    return receipt, result.get("structuredContent", result)


def case_record(symbol, upstream):
    security_id, cusip, predecessor, effective, effective_text, alert = CASES[symbol]
    issuer_receipt, issuer_html = get(f"{EXCHANGE}{alert}")
    for marker in (cusip, predecessor, symbol, effective_text):
        if marker.encode() not in issuer_html:
            raise ValueError(f"Nasdaq identity not recovered: {symbol} / {marker}")
    catalog_receipt, listing = rpc("tools/call", {"name": "get_ticker", "arguments": {"symbol": symbol}})
    if listing["symbol"] != symbol or not listing["first_date"] <= TARGET <= listing["last_date"]:
        raise ValueError(f"Archive catalog identity or broad date window changed: {symbol}")
    if upstream["security_id"] != security_id or upstream["formal_return"] is not None:
        raise ValueError(f"Unexpected prior evidence for {security_id}")
    price = listing["single_ticker_prices_usd"][0]
    return {
        "security_id": security_id, "frozen_unit": upstream["original_symbol"],
        "successor_warrant": symbol, "historical_cusip": cusip, "historical_predecessor_warrant": predecessor,
        "nasdaq_effective_date": effective, "nasdaq_identity_source": issuer_receipt,
        "needed_session_date": TARGET, "scheduled_open_local": f"{TARGET}T09:30:00-04:00",
        "scheduled_open_utc": f"{TARGET}T13:30:00Z",
        "stock_data_archive": {
            "catalog_receipt": catalog_receipt, "symbol_page": listing["page_url"],
            "first_date": listing["first_date"], "last_date": listing["last_date"],
            "date_range_contains_target": True, "target_date_trade_rows_observed": False,
            "single_ticker_product": price["product"], "list_price_usd": price["price"],
        },
        "data_required": {
            "currency_and_unit": "Nominal USD per full warrant",
            "record": "Nasdaq official opening mark or sequence proving the first eligible trade if there was no cross",
            "fields": ["historical identifier", "exchange", "event timestamp", "report timestamp", "price",
                       "sale condition or opening status", "sequence", "corrections", "applicable internal-use license"],
        },
        "daily_ohlc_open": None, "official_nasdaq_open": None, "eligible_trade_open": None, "close": None,
        "formal_return": None,
    }


def main():
    upstream_path = HERE.parent / "wave14" / "review.json"
    upstream_bytes = upstream_path.read_bytes()
    if sha256(upstream_bytes).hexdigest() != UPSTREAM_SHA:
        raise ValueError("Wave 14 review hash mismatch")
    prior = json.loads(upstream_bytes)
    prior_by_id = {case["security_id"]: case for case in prior["case_findings"]}
    init_receipt, init = rpc("initialize", {"protocolVersion": "2025-03-26", "capabilities": {},
                                           "clientInfo": {"name": "public-reference-check", "version": "1.0"}})
    tools_receipt, tools = rpc("tools/list", {})
    sample_receipt, samples = rpc("tools/call", {"name": "get_sample_files", "arguments": {}})
    raw_sample_receipt, raw_samples = get(f"{ARCHIVE}/samples/index.json")
    sample_files = [{key: row[key] for key in ("file", "symbol", "date", "dataset")}
                    for row in samples["files"]]
    if sample_files != [{key: row[key] for key in ("file", "symbol", "date", "dataset")}
                        for row in json.loads(raw_samples)["files"]]:
        raise ValueError("Vendor public free sample index differs from anonymous MCP")
    if any(row["symbol"] in CASES for row in sample_files):
        raise ValueError("Vendor added a relevant free sample; review before reusing this report")
    if "does not return prices" not in init["instructions"]:
        raise ValueError("Catalog capabilities have changed; review")
    with ThreadPoolExecutor(max_workers=4) as pool:
        cases = list(pool.map(lambda symbol: case_record(symbol, prior_by_id[CASES[symbol][0]]), CASES))
        folder_results = list(pool.map(get, [
            f"{ARCHIVE}/archive/preview.json", f"{ARCHIVE}/archive/ticks-2021.json",
            f"{ARCHIVE}/archive/bars-2021.json", NASDAQ_SAMPLES,
        ]))
    preview = json.loads(folder_results[0][1])
    if preview["date"] == TARGET or preview["symbol"] in CASES:
        raise ValueError("Public default preview changed to a relevant symbol or date")
    nasdaq_raw = folder_results[-1][1]
    for date_marker in (b"S070121-v50", b"07012021.NASDAQ_ITCH50"):
        if not nasdaq_raw or date_marker in nasdaq_raw:
            raise ValueError("Nasdaq public sample revision requires inspection")
    if any(receipt["http_status"] != 404 for receipt, _ in folder_results[1:3]):
        raise ValueError("Website 2021 preview route changed; inspect public output")
    result = {
        "status": "ISSUES", "target": TARGET, "cases": cases,
        "prior_review": {"path": str(upstream_path), "sha256": UPSTREAM_SHA},
        "public_catalog": {"init": init_receipt, "server_info": init["serverInfo"],
                           "tool_list": tools_receipt, "tools": [row["name"] for row in tools["tools"]],
                           "sample_receipts": [sample_receipt, raw_sample_receipt], "sample_files": sample_files,
                           "default_preview": {"symbol": preview["symbol"], "date": preview["date"]},
                           "preview_routes": [receipt for receipt, _ in folder_results[:3]],
                           "nasdaq_sample_directory": folder_results[-1][0]},
        "strict_open_rows_found": 0, "new_formal_labels": 0, "strict_202105_remaining": prior["remaining"]["strict_202105"],
    }
    (HERE / "public_open_evidence.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"cases": len(cases), "free_samples": len(sample_files), "preview": preview["symbol"],
                      **{key: result[key] for key in ("strict_open_rows_found", "new_formal_labels",
                                                      "strict_202105_remaining")}}))


if __name__ == "__main__":
    main()
