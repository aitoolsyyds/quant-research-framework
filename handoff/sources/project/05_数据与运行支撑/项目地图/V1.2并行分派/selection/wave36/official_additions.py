"""Read additional dated exchange notices and targeted current-class issuer documents."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from bs4 import BeautifulSoup
from collect_documents import ALERTS, nas_doc, read_html, clean
from collect_public import HERE

NEW = {"AMCIU1": "ECA2021-14", "INAQU1": "ECA2021-18", "MCACU1": "ECA2021-20",
       "NPAUU": "ECA2021-59", "HECCU": "ECA2021-111", "HOLUU": "ECA2021-123",
       "IGACU1": "ECA2023-25", "MLACU1": "ECA2023-346", "SVACU1": "ECA2021-156",
       "TDACU1": "ECA2021-241", "ROCCU": "ECA2021-155", "RSVAU": "ECA2021-132",
       "ACACU1": "ECA2021-109", "BLUWU1": "ECA2021-196", "TVACU1": "ECA2022-26",
       "MCEP": "ECA2021-2"}
FILES = {
    "ACKIT": ["2021-02-02", "ACKIT", "https://www.sec.gov/Archives/edgar/data/1790121/000121390021006178/ea134441-8k_ackrell.htm"],
    "ACKIU": ["2020-12-21", "ACKIU", "https://www.sec.gov/Archives/edgar/data/1790121/000121390020044797/ea132248ex99-1_ackrell1.htm"],
    "ACACU1": ["2020-12-10", "ACACU", "https://www.sec.gov/Archives/edgar/data/1823878/000110465920134100/tm2038224d1_8k.htm"],
    "BLUWU1": ["2021-02-08", "BLUWU", "https://www.sec.gov/Archives/edgar/data/1817944/000121390021007395/ea134853-8k_bluewateracq.htm"],
    "PCTTU": ["2020-11-16", "ROCHU", "https://www.sec.gov/Archives/edgar/data/1796303/000110465920125417/tm2034234-1_8k.htm"],
    "LSEA_PRE": ["2020-10-26", "LFAC", "https://www.sec.gov/Archives/edgar/data/1721386/000173112220001085/e2182_8-k.htm"],
    "UWMC": ["2020-11-09", "GHIV", "https://www.sec.gov/Archives/edgar/data/1783398/000119312520288738/d817299ddefa14a.htm"],
    "UWMC_ID": ["2020", "382865103", "https://www.sec.gov/Archives/edgar/data/1650149/000114554920050598/primary_doc.xml"],
    "UWMC_POST": ["2021-01-22", "UWMC", "https://www.sec.gov/Archives/edgar/data/1783398/000119312521014912/d110523d8k.htm"],
    "PAA": ["2020-12-01", "Common Units", "https://www.sec.gov/Archives/edgar/data/1070423/000110465920131091/tm2037363d1_8k.htm"],
    "PAA_ID": ["2020", "726503105", "https://www.sec.gov/Archives/edgar/data/1070423/000110465916158394/a16-21939_1sc13d.htm"],
    "STAY": ["2020-04", "30224P200", "https://www.sec.gov/Archives/edgar/data/1507563/000110465920047427/a20-16009_2sc13d.htm"],
    "SVSVU": ["2020-12-08", "SVSVU", "https://www.sec.gov/Archives/edgar/data/1822966/000110465920133060/tm2037480d2_ex99-1.htm"],
    "PAYA_UNIT_CONFLICT": ["2020", "31811A309", "https://www.sec.gov/Archives/edgar/data/1681717/000114554920067490/primary_doc.xml"],
    "MCEP": ["2020-08-10", "MCEP", "https://www.sec.gov/Archives/edgar/data/1527709/000156459020040304/R1.htm"],
}


def document(item):
    key, (date, token, url) = item
    result = {"source_document_date": date, "url": url, "token": token}
    try:
        digest, soup = read_html(url)
        strong = [clean(q.get_text(" ", strip=True)) for q in soup.find_all("tr")
                  if token in q.get_text(" ", strip=True) and len(clean(q.get_text(" ", strip=True))) < 550]
        text = clean(soup.get_text(" ", strip=True))
        pos = text.find(token)
        if pos < 0:
            raise ValueError("PUBLIC_CLASS_OR_CUSIP_TOKEN_MISSING")
        result.update({"document_sha256": digest, "table_matches": strong[:10],
                       "bounded_context": text[max(0, pos - 180):pos+230]})
    except (OSError, ValueError) as error:
        result["error"] = str(error)
    return key, result


if __name__ == "__main__":
    ALERTS.update(NEW)
    with ThreadPoolExecutor(max_workers=4) as pool:
        notices = dict(pool.map(nas_doc, NEW))
        filings = dict(pool.map(document, FILES.items()))
    (HERE / "OFFICIAL_ADDITIONS.json").write_text(json.dumps({"NASDAQ": notices, "SEC": filings},
                                                        ensure_ascii=False, indent=2)+"\n")
