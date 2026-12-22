"""Trace unresolved historical vendor dates to SEC acceptance or earnings notices."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
from functools import cache
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from history import sha, write_csv
from pilot_checks import FORMS, NY, OUT, RAW
from vendor_filing_bridge import require_external_output

EXACT_MATCH = "EXACT_PERIOD_DAY_ACCEPTED_BEFORE_DECISION_DAY"
ALTERNATE_MATCH = "REGULAR_PERIOD_AND_NY_ACCEPTANCE_DATE"
EARNINGS_ITEM = re.compile(r"(?<![\d.])2\.02(?![\d.])")


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def submissions(book, cik):
    try:
        profile = json.loads(book.read(f"CIK{cik}.json"))["filings"]
    except KeyError:
        return ()
    groups = [profile["recent"]]
    groups.extend(json.loads(book.read(item["name"])) for item in profile["files"]
                  if item["filingTo"] >= "2018-01-01" and item["filingFrom"] <= "2024-05-01")
    filings = {}
    for group in groups:
        keys = ("accessionNumber", "form", "reportDate", "filingDate", "acceptanceDateTime")
        items = group.get("items", [""] * len(group["form"]))
        columns = [group[key] for key in keys] + [items]
        for acc, form, period, day, utc, item in zip(*columns, strict=True):
            earnings = form in {"8-K", "8-K/A"} and EARNINGS_ITEM.search(item or "")
            if not utc or (form not in FORMS and not earnings):
                continue
            instant = datetime.fromisoformat(utc)
            if instant.tzinfo is None:
                raise ValueError(f"SEC accepted time lacks a timezone: {acc}")
            filings[acc] = (acc, form, period, day, instant)
    return list(filings.values())


def evaluate(row, filings, cutoff):
    period = row["report_period"]
    day = row["vendor_selected_filing_day"]
    decision_day = cutoff.astimezone(NY).date().isoformat()
    if not day or not filings:
        return "MISSING_VENDOR_DATE_OR_SEC_PROFILE", [], []
    regular, earnings = [], []
    for filing in filings:
        _, form, report_period, filed, accepted = filing
        accepted_day = accepted.astimezone(NY).date().isoformat()
        if accepted >= cutoff or max(accepted_day, filed) >= decision_day:
            continue
        if form in FORMS and report_period == period and accepted_day == day:
            regular.append(filing)
        if form in {"8-K", "8-K/A"} and day in (filed, accepted_day):
            earnings.append(filing)
    if len(regular) == 1:
        status = ALTERNATE_MATCH
    elif regular:
        status = "MULTIPLE_REGULAR_ACCEPTANCE_CANDIDATES"
    elif earnings:
        status = "ITEM_2_02_DATE_ONLY"
    else:
        status = "NO_PRIOR_DAY_ACCEPTANCE_OR_EARNINGS_NOTICE_MATCH"
    return status, regular, earnings


def encode(filings):
    return json.dumps([[a, form, period, day, accepted.isoformat()]
                       for a, form, period, day, accepted in sorted(filings)], separators=(",", ":"))


def main():
    source = OUT / "试点月SEC申报时点与财报版本匹配"
    destination = OUT / "试点月SEC日期缺口追证"
    require_external_output(destination)
    prior = json.loads((source / "验收.json").read_text())
    components = source / "逐字段申报匹配.csv"
    pilot = OUT / "pilot.csv"
    book_path = RAW / "submissions.zip"
    inputs = {key: sha(path) for key, path in
              (("components", components), ("pilot", pilot), ("submissions", book_path))}
    if inputs != {"components": prior["versions_sha256"], "pilot": prior["source_digests"]["pilot"],
                  "submissions": prior["source_digests"]["submissions_zip"]}:
        raise ValueError("Historical source digests differ from prior evidence")
    pilot_rows = {(r["month"], r["security_id"]): r for r in read_csv(pilot)}
    detail, by_security = [], defaultdict(Counter)
    with ZipFile(book_path) as book:
        @cache
        def lookup(cik):
            return submissions(book, cik)

        for row in read_csv(components):
            if row["status"] == EXACT_MATCH:
                continue
            key = row["month"], row["security_id"]
            original = pilot_rows[key]
            cutoff = datetime.fromisoformat(original["cutoff_utc"])
            status, regular, earnings = evaluate(row, lookup(row["sec_cik_candidate"]), cutoff)
            by_security[key][status] += 1
            detail.append({**row, "ticker": original["historical_ticker"], "cutoff_utc": cutoff.isoformat(),
                           "new_status": status, "regular_acceptance_candidates": encode(regular),
                           "item_2_02_candidates": encode(earnings)})
    if (len(detail), len(by_security)) != (257, 56):
        raise ValueError("Historical gap cohort no longer matches the prior evidence")
    security_rows, months = [], defaultdict(Counter)
    for (month, sid), counts in sorted(by_security.items()):
        complete = counts.total() == counts[ALTERNATE_MATCH]
        months[month]["examined_ratios"] += 1
        months[month]["additional_full_date_corroboration"] += complete
        months[month]["unresolved_ratios"] += not complete
        security_rows.append({
            "month": month, "security_id": sid, "ticker": pilot_rows[(month, sid)]["historical_ticker"],
            "all_remaining_components_have_unique_regular_candidates": complete,
            "gap_components": counts.total(), "component_statuses": json.dumps(counts, sort_keys=True),
        })
    result = {
        "inputs_sha256": inputs, "component_rows": len(detail),
        "component_statuses": Counter(r["new_status"] for r in detail),
        "ratios_by_month": months,
        "limits": [
            "Uses candidate CIK. Unique regular candidates corroborate report period and a pre-decision SEC date.",
            "Item 2.02 matches use date metadata only. They establish neither the earnings period nor component values.",
            "The SEC acceptance timestamp does not establish when the vendor delivered a value.",
        ],
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".sec-date-gaps-", dir=destination) as temporary:
        stage = Path(temporary)
        write_csv(stage / "逐字段追证.csv", detail)
        write_csv(stage / "逐股追证.csv", security_rows)
        result["outputs_sha256"] = {file.name: sha(file) for file in sorted(stage.iterdir())}
        (stage / "验收.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        for name in ("逐字段追证.csv", "逐股追证.csv", "验收.json"):
            (stage / name).replace(destination / name)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
