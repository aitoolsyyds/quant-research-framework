"""Recompute all remaining custom GP/AT samples from rendered EDGAR statements."""

from collections import Counter
from datetime import datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from fiscal_clock import NY
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output, sec_filings, sha, write_csv

# SEC consolidated statements, USD thousands. Each path includes the EDGAR accession.
SOURCES = {
    "K24Q3": "1711279/000171127924000056/krys-20240930.htm",
    "K24FY": "1711279/000171127925000008/krys-20241231.htm",
    "K25Q1": "1711279/000171127925000044/krys-20250331.htm",
    "K25Q2": "1711279/000171127925000077/krys-20250630.htm",
    "K25Q3": "1711279/000171127925000087/krys-20250930.htm",
    "K25FY": "1711279/000171127926000016/krys-20251231.htm",
    "K26Q1": "1711279/000171127926000043/krys-20260331.htm",
    "K26Q2": "1711279/000171127926000057/krys-20260630.htm",
    "M25Q2": "1759425/000175942525000041/mirm-20250630.htm",
    "M25Q3": "1759425/000175942525000054/mirm-20250930.htm",
    "M25FY": "1759425/000175942526000013/mirm-20251231.htm",
    "M26Q1": "1759425/000175942526000037/mirm-20260331.htm",
    "R24SEP": "1635088/000114036124046019/R4.htm",
    "R24DEC": "1635088/000114036125003661/ef20039028_10q.htm",
    "R25MAR": "1635088/000114036125020715/ef20047582_10k.htm",
    "R25JUN": "1635088/000114036125030001/ef20050394_10q.htm",
    "R25SEP": "1635088/000163508825000016/roiv-20250930.htm",
    "R25DEC": "1635088/000163508826000011/roiv-20251231.htm",
    "R26MAR": "1635088/000163508826000061/roiv-20260331.htm",
    "R26JUN": "1635088/000163508826000090/roiv-20260630.htm",
}


def accession(ref):
    number = SOURCES[ref].split("/")[1]
    return f"{number[:10]}-{number[10:12]}-{number[12:]}"


def cases():
    k25_q1 = 88183 - 5028
    k25_q2 = 96042 - 7165
    k25_q3 = 97800 - 4263
    k25_nine_months = 282025 - 16457
    k24_nine_months = 199376 - 15112
    k25_fy = 389130 - 23049
    k26_q1 = 116357 - 6323
    k26_q2 = 119222 - 6437
    m25_nine_months = 372380 - 71976
    m25_fy = 521312 - 100240
    m26_q1 = 159882 - 28805
    r25_fy = 29053 - 911
    r26_fy = 8260 - 1285
    r25_jun = 2170 - 154
    r25_sep = 1571 - 111
    r25_dec = 1999 - 700
    r26_jun = 1442 - 284
    r24_dec_ytd = 21483 - 706
    r25_dec_ytd = 5740 - 965
    return {
        "K25Q3": (("K24FY", "K24Q3", "K25Q1", "K25Q2", "K25Q3"),
                  (290515 - 20061 - k24_nine_months, k25_q1, k25_q2, k25_q3),
                  290515 - 20061 + k25_nine_months - k24_nine_months, 1240094),
        "K26Q1": (("K25Q2", "K25Q3", "K25FY", "K25Q1", "K26Q1"),
                  (k25_q2, k25_q3, k25_fy - k25_nine_months, k26_q1),
                  k25_fy + k26_q1 - k25_q1, 1396967),
        "K26Q2": (("K25Q3", "K25FY", "K26Q1", "K25Q2", "K26Q2"),
                  (k25_q3, k25_fy - k25_nine_months, k26_q1, k26_q2),
                  k25_fy + (235579 - 12760) - (184225 - 12193), 1500648),
        "M26Q1": (("M25Q2", "M25Q3", "M25FY", "M26Q1"),
                  (127785 - 23421, 133010 - 25537, m25_fy - m25_nine_months, m26_q1),
                  m25_fy + m26_q1 - ((239370 - 46439) - (127785 - 23421)), 890916),
        "R25SEP": (("R24SEP", "R24DEC", "R25MAR", "R25JUN", "R25SEP"),
                   (9018 - 259, r25_fy - r24_dec_ytd, r25_jun, r25_sep),
                   r25_fy + (3741 - 265) - (12465 - 447), 5062598),
        "R25DEC": (("R24DEC", "R25MAR", "R25JUN", "R25SEP", "R25DEC"),
                   (r25_fy - r24_dec_ytd, r25_jun, r25_sep, r25_dec),
                   r25_fy + r25_dec_ytd - r24_dec_ytd, 5225368),
        "R26JUN": (("R25JUN", "R25SEP", "R25DEC", "R26MAR", "R26JUN"),
                   (r25_sep, r25_dec, r26_fy - r25_dec_ytd, r26_jun),
                   r26_fy + r26_jun - r25_jun, 5306493),
    }


def main():
    require_external_output(OUT)
    archived, report = bound_rows(
        ("2026自定义主表逐股补证", "2026自定义主表覆盖"), "evidence_sha256"
    )
    cover, cover_report = bound_rows(
        ("2026历史证券资格与财报封面逐股复核", "2026历史证券资格与财报封面覆盖"), "evidence_sha256"
    )
    if report["frozen_rule_sha256"] != sha(RULE_FILE) or cover_report["expanded_sha256"] != report["evidence_sha256"]:
        raise ValueError("Fiscal and issuer evidence refer to different frozen inputs")
    versions = {accession(ref): case for ref, case in cases().items()}
    with ZipFile(RAW / "submissions.zip") as book:
        filings = {cik: sec_filings(book, cik, "2024", "2026") for cik in ("0001635088", "0001711279", "0001759425")}
    output, totals, checked_versions = [], Counter(), set()
    for key, row in sorted(archived.items()):
        if row["new_ratio_candidate"] != "True" or cover[key]["checked_original_annual_report"]:
            continue
        latest = cover[key]["sec_latest_accession"]
        refs, four, paired, assets = versions[latest]
        cik = row["issuer_cik_candidate"]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        records = [filings[cik][accession(ref)] for ref in refs]
        if any(record[3] >= cutoff or record[2] >= cutoff.astimezone(NY).date().isoformat() for record in records):
            raise ValueError(f"Source filing is not available before the cutoff: {key}")
        archive_ratio = Fraction(row["expanded_face_ratio_candidate"])
        four_gross = sum(four)
        matches = Fraction(four_gross, assets) == archive_ratio
        status = ("FOUR_QUARTERS_AND_YTD_EXACT" if four_gross == paired else
                  "FOUR_QUARTERS_EXACT_YTD_1K_DIFFERENCE" if abs(four_gross - paired) == 1 else
                  "FOUR_QUARTERS_EXACT_YTD_DIFFERENCE") if matches else "FOUR_QUARTERS_CONFLICT"
        totals[status] += 1
        checked_versions.add(latest)
        output.append({
            "month": key[0], "security_id": key[1], "ticker": row["ticker"], "cutoff_utc": row["cutoff_utc"],
            "latest_accession": latest, "latest_report_period": filings[cik][latest][1],
            "four_quarters_gross_usd_thousands": "|".join(map(str, four)), "four_quarters_total": four_gross,
            "paired_ytd_total": paired, "period_end_assets_usd_thousands": assets, "status": status,
            "archive_ratio": archive_ratio, "four_quarters_ratio": Fraction(four_gross, assets),
            "source_urls": "|".join("https://www.sec.gov/Archives/edgar/data/" + SOURCES[ref] for ref in refs),
        })
    if len(output) != 14 or checked_versions != versions.keys():
        raise ValueError("Did not review the complete remaining quarterly sample")
    with TemporaryDirectory(prefix=".quarter-cover-", dir=OUT) as tmp:
        panel = Path(tmp) / "2026自定义毛利跨季度原报复算.csv"
        result = Path(tmp) / "2026自定义毛利跨季度覆盖.json"
        write_csv(panel, output)
        receipt = {"outcomes_read": False, "frozen_rule_sha256": sha(RULE_FILE), "rows": len(output),
                   "checked_versions": len(checked_versions), "totals": totals, "sha256": sha(panel),
                   "inputs": [report["evidence_sha256"], cover_report["evidence_sha256"]]}
        result.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        result.replace(OUT / result.name)
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
