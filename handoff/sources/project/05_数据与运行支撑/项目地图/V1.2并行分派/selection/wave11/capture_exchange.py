"""Capture only structured identity facts from the seven public Nasdaq notices."""
from datetime import date
from hashlib import sha256
from html import unescape
import json
from pathlib import Path
import re
from urllib.request import urlopen


HERE = Path(__file__).resolve().parent
PATTERN = re.compile(
    r"Current CUSIP: ([A-Z0-9]{9}) New CUSIP: ([A-Z0-9]{9}) Current Symbol: ([A-Z0-9]+) "
    r"New Symbol: ([A-Z0-9]+) (?:Anticipated )?Marketplace Effective Date: "
    r"[A-Za-z]+,? ([A-Za-z]+ \d+, \d{4})"
)


def main():
    terms = json.loads((HERE/"unit_terms.json").read_text())
    entries = {}
    for case in terms["cases"]:
        number = case["notice"]
        url = f"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-{number}"
        with urlopen(url,timeout=15) as response:
            raw = response.read()
            status = response.status
        text = " ".join(unescape(re.sub(r"<[^>]+>", " ", raw.decode())).split())
        records = PATTERN.findall(text)
        day = date.fromisoformat(case["first_successor_market_day"])
        display_day = f"{day:%B} {day.day}, {day.year}"
        if len(records) != 2 or not all(record[-1] == display_day for record in records):
            raise ValueError(f"Insufficient dated Nasdaq records for ECA2021-{number}")
        fields = ("old_cusip","new_cusip","old_symbol","new_symbol","market_effective_date_text")
        entries[str(number)] = {"url":url,"http_status":status,"html_sha256":sha256(raw).hexdigest(),
                               "rows":[dict(zip(fields,record,strict=True)) for record in records]}
    (HERE/"exchange_notices.json").write_text(json.dumps(entries,ensure_ascii=False,indent=2)+"\n")
    print(f"Read {len(entries)} official Nasdaq pages and captured {sum(len(x['rows']) for x in entries.values())} identities.")


if __name__ == "__main__":
    main()
