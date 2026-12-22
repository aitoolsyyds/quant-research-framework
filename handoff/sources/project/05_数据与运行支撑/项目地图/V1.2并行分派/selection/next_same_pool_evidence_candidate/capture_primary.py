"""Record the exact CFBI/AFBI public filing clocks and exchange text."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave40"))
from capture_public import extract, clean, request
from bs4 import BeautifulSoup

SOURCES = {
    "old_share_identity": ("1691507", "0001104659-20-023932", "tm209693d1_sc13g.htm",
                           ("Community First Bancshares, Inc.", "Common Stock", "20369M104")),
    "old_listing": ("1691507", "0000943374-20-000021", "form8k_010720.htm",
                    (r"Common Stock, par value \$0.01 per share", r"CFBI", r"The Nasdaq Stock Market LLC")),
    "contract": ("1823406", "0001193125-20-301235", "d26823d424b3.htm",
                 (r"No fractional shares of Affinity Bancshares common stock will be issued",
                  r"multiplying the fractional share interest to which the holder otherwise would be entitled by the \$10.00 per share offering price")),
    "expected_ratio": ("1691507", "0000943374-21-000020", "ex99-1_8k011221.htm",
                       (r"customary closing conditions", r"0\.90686", r"cash will be paid in lieu of any fractional shares")),
    "completion": ("1823406", "0000943374-21-000040", "ex99-1_8k012021.htm",
                   (r"January 20, 2021", r"has completed its conversion", r"ceased to exist effective upon the closing",
                    r"the Nasdaq Capital Market")),
    "later_ratio_confirmation": ("1823406", "0001564590-21-017146", "R26.htm",
                                 (r"was exchanged for 0\.90686 shares",)),
}


def main():
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = dict(zip(SOURCES, pool.map(lambda pair: extract(*pair), SOURCES.items()), strict=True))
    for row in results.values():
        if "primary_source_checks" in row:
            row["exact_source_checks_passed"] = len(row.pop("primary_source_checks"))
    url = "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-6"
    raw = request(url, 2_000_000)
    page = clean(BeautifulSoup(raw, "html.parser").get_text(" ", strip=True))
    matches = ["Wednesday, January 20, 2021", "became effective today, January 20, 2021",
               "Current CUSIP: 20369M104", "New CUSIP: 00832E103", "0.90686", "Thursday, January 21, 2021"]
    if not all(item in page for item in matches):
        raise ValueError("Nasdaq transition text did not match")
    (HERE / "PUBLIC_READBACK.json").write_text(json.dumps({
        "local_public_capture_at_utc": datetime.now(timezone.utc).isoformat(),
        "edgar": results, "nasdaq": {"url": url, "raw_sha256": sha256(raw).hexdigest(), "exact_source_checks_passed": len(matches),
                                     "cusips": ["20369M104", "00832E103"], "ratio": "0.90686",
                                     "effective_date": "2021-01-20", "successor_market_effective_date": "2021-01-21",
                                     "publication_page_date": "2021-01-20", "exact_original_publication_at": None},
        "historical_project_first_intake_at": None,
    }, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
