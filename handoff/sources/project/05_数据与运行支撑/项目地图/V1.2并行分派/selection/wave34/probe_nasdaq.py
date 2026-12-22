"""Capture the public historical halt/status query for the four frozen sessions."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
from urllib.parse import urlencode
from xml.etree import ElementTree as XML


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave22")))
from capture_public import DAYS, directory, get


TARGET = {"HVBC", "IBAL", "ICCH", "PARF", "PAICU", "REVBU", "CRSAU", "LVOXU", "MFCO", "VINCU", "TMTSU", "TMTSU1"}
NDAQ = "{http://www.nasdaqtrader.com/}"
CONTROLS = {"20210104": "SMTX", "20210201": "WFG", "20210301": "ATNX", "20210401": "ELOX"}


def query(job):
    parameter, day = job
    formatted = datetime.strptime(day, "%Y%m%d").strftime("%m%d%Y")
    expected = datetime.strptime(day, "%Y%m%d").strftime("%m/%d/%Y")
    url = "https://www.nasdaqtrader.com/rss.aspx?" + urlencode({"feed": "tradehalts", parameter: formatted})
    receipt, raw = get(url)
    if receipt.get("status") != 200 or not raw:
        return {"kind": parameter, "date": day, "url": url, "http": receipt, "validated_rss": False}
    parsed = XML.fromstring(raw)
    channel = parsed.find("channel")
    assert parsed.tag == "rss" and channel.findtext("description") == "NASDAQ Trade Halts"
    items = channel.findall("item")
    assert len(items) == int(channel.findtext(NDAQ + "numItems")) > 0
    rows = [{element.tag.removeprefix(NDAQ): (element.text or "").strip()
             for element in item if element.tag.startswith(NDAQ)} for item in items]
    date_field = "HaltDate" if parameter == "haltdate" else "ResumptionDate"
    returned_same_date = [row for row in rows if row.get(date_field) == expected]
    assert returned_same_date
    control = [row for row in returned_same_date if row["IssueSymbol"] == CONTROLS[day]]
    if parameter == "haltdate":
        assert control, f"Missing known same-day control {day}"
    return {"kind": parameter, "date": day, "url": url, "http": receipt, "validated_rss": True,
            "feed_published_at": channel.findtext("pubDate"), "nonempty_rows": len(rows),
            "rows_matching_requested_event_date": len(returned_same_date), "same_date_sample": returned_same_date[0],
            "positive_control": control, "target_matches": [row for row in rows if row["IssueSymbol"] in TARGET]}


def main():
    jobs = [(name, day) for day in DAYS for name in ("haltdate", "resumedate")]
    urls = [f"https://emi.nasdaq.com/ITCH/Nasdaq%20{name}ITCH/" for name in ("", "BX%20", "PSX%20")]
    with ThreadPoolExecutor(max_workers=6) as pool:
        halts = list(pool.map(query, jobs))
        itch = list(pool.map(directory, urls))
    receipt = {"at": datetime.now(timezone.utc).isoformat(), "public_rss": halts, "public_itch_directories": itch,
               "rss_contract": "https://nasdaqtrader.com/snippets/tradehaltaccordion.html",
               "primary_itch_source_description": "https://data.nasdaq.com/databases/NTV",
               "scope": "RSS returns recorded starts/resumptions, not whether any trade happened or the security's trading status continuously. Public ITCH directory enumeration is neither a full archive search nor negative trade evidence."}
    path = HERE / "NASDAQ_PUBLIC_PROBES.json"
    with path.open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert json.loads(path.read_text()) == receipt
    print(json.dumps({"public_rss_responses": len(halts), "valid_rss": sum(row["validated_rss"] for row in halts),
                      "public_itch_directories": len(itch), "target_status_events": [row.get("target_matches") for row in halts]}))


if __name__ == "__main__":
    assert __debug__
    main()
