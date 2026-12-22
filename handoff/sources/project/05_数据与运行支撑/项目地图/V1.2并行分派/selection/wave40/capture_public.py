"""Capture narrowly scoped primary-source filing rows and exact EDGAR acceptance clocks."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave36"))
from collect_public import request
from collect_documents import clean

SEC = "https://www.sec.gov/Archives/edgar/data/"
SOURCES = {
    "mcep_exact": ("1535847", "0001580642-20-002689", "xslForm13F_X01/infotable.xml",
                   ("MID CON ENERGY PARTNERS LP", "59560V208", r"UNIT REPSTG LTD")),
    "mcep_class_tier": ("1071993", "0001193125-20-320946", "d39825d424b3.htm",
                   (r"Mid-Con common units currently trade on the Nasdaq Global Select Market",)),
    "mcep_postsplit": ("1527709", "0001564590-20-054813", "mcep-ex991_7.htm",
                   (r"reverse unit split.*occurred on April 9, 2020",)),
    "mcep_proposed_tier_conflict": ("1527709", "0001564590-20-012035", "mcep-ex991_6.htm",
                   (r"expected to continue to trade.*MCEP.*NASDAQ Capital Market",)),
    "inaqu_exact": ("1539041", "0001539041-20-000008", "PM13f-infotable_09302020.xml",
                   ("INSU ACQUISITION CORP II", "457821304", r"UNIT")),
    "inaqu_exact_2021": ("1812285", "0001041062-21-000024", "ACM_13G_INSU_II_1.26.21.txt",
                   (r"457821304", r"each consisting of one share of Class A common stock and one-third of one redeemable warrant")),
    "inaqu_class_tier": ("1819035", "0001213900-20-037050", "f10q0920_insuacquisition2.htm",
                   (r"one-third of one redeemable warrant INAQU NASDAQ Capital Market",)),
    "inaqu_class_tier_january": ("1819035", "0001213900-21-000812", "ea132849-8k_insuacq2.htm",
                   (r"one-\s*third of one Warrant INAQU Nasdaq Capital Market",)),
    "mcacu_exact_cert": ("1803914", "0001104659-20-066453", "tm2013769d7_ex4-1.htm",
                   (r"MCACU", r"62401M\s*205", r"ONE RIGHT TO RECEIVE ONE-TENTH")),
    "mcacu_exact_issued": ("1803914", "0001357550-20-000052", "mcacu13g19jun2020.htm",
                   (r"Mountain Crest Acquisition Corp", r"Units", r"62401M205")),
    "mcacu_tier": ("1803914", "0001104659-20-069959", "tm2021796d1_424b4.htm",
                   (r"Nasdaq Capital Market",r"MCACU")),
    "mcacu_effective": ("1803914", "0001104659-21-003075", "tm2034213-6_prer14a.htm",
                   (r"MCAC Units commenced trading on the Nasdaq Stock Market on June 5, 2020",
                    r"commenced separate trading from the MCAC Units on August 27, 2020")),
    "amciu_exact": ("1167487", "0001667731-19-000016", "infotable.xml",
                   ("AMCI ACQUISITION CORP", "00165R200", r"UNIT")),
    "amciu_exact_13g": ("1165408", "0000902664-18-004199", "p18-2147sc13g.htm",
                   (r"CUSIP number for the units.*00165R200",)),
    "amciu_class": ("1744494", "0001140361-20-025383", "brhc10016392_10q.htm",
                   (r"one share of Class A Common Stock and one Redeemable Warrant AMCIU",)),
    "amciu_tier": ("1744494", "0001140361-20-007211", "form10k.htm",
                   (r"NASDAQ Capital Market under the symbols .AMCIU,",r"units commenced public trading on November 16, 2018")),
    "amciu_split": ("1744494", "0001140361-18-045621", "ex99_1.htm",
                   (r"commencing December 26, 2018",r"will continue to trade on The Nasdaq Capital Market under the symbol .AMCIU")),
}
XML_ROWS = {"mcep_exact","inaqu_exact","amciu_exact"}
NASDAQ = {"MCEP":"ECA2021-2","INAQU1":"ECA2021-18","MCACU1":"ECA2021-20","AMCIU1":"ECA2021-14"}


def extract(key, spec):
    cik, accession, filename, patterns = spec
    folder = SEC + f"{cik}/{accession.replace('-', '')}/"
    index, url = folder + accession + "-index.htm", folder + filename
    output = {"url":url,"filing_index_url":index,"accession":accession}
    try:
        raw = request(url, 15_000_000)
        raw_index = request(index, 2_000_000)
        filing_index = clean(BeautifulSoup(raw_index, "html.parser").get_text(" ",strip=True))
        match = re.search(r"Accepted\s+(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", filing_index)
        if match is None:
            raise ValueError("EDGAR_ACCEPTANCE_CLOCK_MISSING")
        accepted = datetime.fromisoformat(match[1]).replace(tzinfo=ZoneInfo("America/New_York"))
        soup = BeautifulSoup(raw,"html.parser")
        text = clean(soup.get_text(" ",strip=True))
        if key in XML_ROWS:
            blocks = [clean(q.get_text(" ",strip=True)) for q in soup.find_all(["infotable","ns1:infotable","tr"])]
            text = next(q for q in blocks if all(re.search(p, q.replace("-"," "),re.I) for p in patterns))
        checks = []
        for pattern in patterns:
            hit = re.search(pattern, text.replace("-"," ") if key in XML_ROWS else text, re.I)
            if hit is None:
                raise ValueError(f"PRIMARY_SOURCE_PATTERN_MISSING:{pattern}")
            checks.append(text[max(0,hit.start()-25):min(len(text),hit.end()+23)])
        output.update({"public_accepted_at_utc":accepted.astimezone(timezone.utc).isoformat(),
                       "public_accepted_at_new_york":accepted.isoformat(),"raw_document_sha256":sha256(raw).hexdigest(),
                       "raw_index_sha256":sha256(raw_index).hexdigest(),"primary_source_checks":checks})
    except (OSError, ValueError, StopIteration) as exc:
        output["error"] = f"{type(exc).__name__}: {exc}"
    return output


def observe_nasdaq(item):
    symbol, eca = item
    url = "https://www.nasdaqtrader.com/TraderNews.aspx?id=" + eca
    raw = request(url, 2_000_000)
    soup = BeautifulSoup(raw,"html.parser")
    header = soup.find(id="NewsHeader")
    lines = [clean(x) for x in header.parent.stripped_strings]
    fragment = [x for x in lines if re.search(r"Monday|Tuesday|Wednesday|Thursday|Friday|CUSIP|suspend|last trad|Marketplace Effective|Limited Partnership",x,re.I)]
    return symbol, {"url": url,"sha256":sha256(raw).hexdigest(),"notice_lines":fragment}


def main():
    with ThreadPoolExecutor(max_workers=3) as pool:
        sec = dict(zip(SOURCES, pool.map(lambda item: extract(*item),SOURCES.items()), strict=True))
        nas = dict(pool.map(observe_nasdaq, NASDAQ.items()))
    output = {"actual_read_at_utc":datetime.now(timezone.utc).isoformat(),"sec":sec,"nasdaq":nas}
    (HERE / "PUBLIC_EVIDENCE.json").write_text(json.dumps(output, indent=2, ensure_ascii=False) + "\n")
    print({k:v.get("public_accepted_at_utc",v.get("error")) for k,v in sec.items()})


if __name__=="__main__":
    main()
