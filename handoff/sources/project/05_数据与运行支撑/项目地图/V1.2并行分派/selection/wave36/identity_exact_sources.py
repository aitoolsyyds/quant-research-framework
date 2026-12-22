"""Read dated public exact CUSIP evidence independently of the 13F run-date proxy."""
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
from collect_public import HERE, request
from collect_documents import clean

SOURCES = {
    "ACACU1": ("G0103T121", "Acies", "1319244", "0001319244-20-000163", "ACAC_13G.htm"),
    "ACKIU": ("00461L204", "ACKIU", "897802", "0001145549-21-001054", "xslFormNPORT-P_X01/primary_doc.xml"),
    "APXTU1": ("03768F201", "APXTU", "897802", "0001145549-20-040564", "xslFormNPORT-P_X01/primary_doc.xml"),
    "HECCU": ("443761200", "HECCU", "1587982", "0001145549-20-068890", "primary_doc.xml"),
    "HOLUU": ("435063201", "HOLUU", "897802", "0001145549-21-001054", "xslFormNPORT-P_X01/primary_doc.xml"),
    "IGACU1": ("449534205", "IG Acquisition Corp", "1819496", "0001193125-20-268066", "d50326dsc13g.htm"),
    "DSACU1": ("G28553124", "Duddell", "1823466", "0001319244-20-000168", "DSAC_SC13G.htm"),
    "SVSVU": ("G8377A116", "Spring Valley", "1822966", "0000902664-20-004145", "p20-2105sc13g.htm"),
    "ROCCU": ("778673202", "ROTH CH ACQUISITION II", "1053994", "0001085146-21-000251", "xslForm13F_X01/infotable.xml"),
    "RSVAU": ("774873202", "Rodgers Silicon Valley", "1828318", "0000905718-20-001165", "rodgers_sc13gdec42020.htm"),
    "LSEA": ("50200K108", "LFAC", "1048703", "0001048703-20-000078", "LFACG2.htm"),
    "PAA": ("726503105", "Plains All American", "1070423", "0001104659-16-158394", "a16-21939_1sc13d.htm"),
    "PAYA": ("31811A309", "FTACU", "1681717", "0001145549-20-067490", "primary_doc.xml"),
    "PCTTU": ("778675207", "ROTH CH ACQUISITION I", "1301050", "0001567619-20-015186", "form13fInfoTable.xml"),
    "STAY": ("30224P200", "Paired Share", "1507563", "0001104659-20-047427", "a20-16009_2sc13d.htm"),
    "UWMC": ("382865103", "GHIV", "1650149", "0001145549-20-050598", "primary_doc.xml"),
}


def inspect(row):
    ticker, (cusip, phrase, cik, accession, doc) = row
    folder = f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}"
    index, url = f"{folder}/{accession}-index.htm", f"{folder}/{doc}"
    result = {"historical_cusip": cusip, "matched_name_or_symbol": phrase, "document": url, "index": index}
    try:
        raw = request(url, 5_000_000)
        soup = BeautifulSoup(raw, "html.parser")
        exact = [clean(p.get_text(" ", strip=True)) for p in soup.find_all(["invstorsec", "infotable", "ns1:infotable"])
                 if cusip in p.get_text(" ", strip=True) and phrase.upper() in str(p).upper()]
        if not exact:
            text = clean(soup.get_text(" ", strip=True))
            for match in re.finditer(re.escape(cusip), text, flags=re.I):
                local = text[max(0, match.start() - 700):match.end()+700]
                if phrase.upper() in local.upper():
                    exact.append(local)
        if not exact:
            raise ValueError("CUSIP_AND_SUBJECT_NOT_IN_SAME_SOURCE_BLOCK")
        raw_index = request(index, 2_000_000)
        text = clean(BeautifulSoup(raw_index, "html.parser").get_text(" ", strip=True))
        filing = re.search(r"Accepted\s+(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", text)
        if filing is None:
            raise ValueError("ACCEPTANCE_TIMESTAMP_MISSING")
        accepted = datetime.fromisoformat(filing[1]).replace(tzinfo=ZoneInfo("America/New_York"))
        result.update({"source_sha256": sha256(raw).hexdigest(), "index_sha256": sha256(raw_index).hexdigest(),
                       "public_accepted_at": accepted.astimezone(timezone.utc).isoformat(),
                       "cusip_and_subject_same_block": True})
    except (OSError, ValueError) as error:
        result["error"] = str(error)
    return ticker, result


def main():
    with ThreadPoolExecutor(max_workers=3) as pool:
        facts = dict(pool.map(inspect, SOURCES.items()))
    payload = json.loads((HERE / "RESULT.json").read_bytes())
    identities, counts = [], Counter()
    for seat in payload["candidate_timeline"]:
        ticker, cutoff = seat["frozen_ticker"], seat["decision_session"]
        direct, notice = facts.get(ticker, {}), seat["marketplace_notice"] or {}
        direct_before = (direct.get("historical_cusip") == seat["historical_cusip"] and
                         direct.get("public_accepted_at") is not None and
                         datetime.fromisoformat(direct["public_accepted_at"]) <
                         datetime.fromisoformat(seat["frozen_member"]["eligibility_asof_utc"]))
        notice_before = (notice.get("current_common_cusip_verbatim") and notice.get("public_day", "9999") < cutoff)
        quarter_before = any(x["cusip"] == seat["historical_cusip"] and x["run_date_before_cutoff"]
                             and x["status"] != "DELETED" for x in seat["sec_13f_observations"])
        if direct_before or notice_before:
            timing = "EXACT_CUSIP_PUBLIC_BEFORE_CUTOFF"
        elif quarter_before:
            timing = "SEC_QUARTER_PRINT_BEFORE_CUTOFF_POSTED_TIME_UNVERIFIED"
        else:
            timing = "PUBLIC_EXACT_CUSIP_EVIDENCE_LATER_OR_NOT_INDEPENDENTLY_TIMED"
        counts[(seat["state"], timing)] += 1
        identities.append({k: seat[k] for k in ("security_id", "frozen_ticker", "score_month", "historical_symbol",
                         "historical_cusip", "state")} | {"exact_cusip_timing": timing})
    summary = {status: {timing: n for (state, timing), n in counts.items() if status == state}
               for status in sorted({state for state, _ in counts})}
    result = {"dated_cusip_evidence": facts, "exact_cusip_timing_counts_seats": summary, "seat_timing": identities,
              "quarter_dates": "The coverage month and PDF run date are known. Date-only reporting does not establish publication clock.",
              "frozen_or_formal_output_written": False}
    (HERE / "EXACT_CUSIP_TIMING.json").write_text(json.dumps(result, indent=2, ensure_ascii=False)+"\n")


if __name__ == "__main__":
    main()
