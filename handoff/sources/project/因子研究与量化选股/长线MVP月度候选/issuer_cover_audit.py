"""Audit the frozen roster's issuer evidence and spot-check new annual GP/AT values."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import FIELD_LEADS, bound_rows
from fiscal_clock import NY
from fsds_coverage import OUT, RAW, RULE_FILE, anchor, month_end, read_input, records
from fsds_coverage import require_external_output, sec_filings, sha, write_csv
from history import INPUTS

# Transcribed from the consolidated statements and EDGAR filing-detail pages.
# Figures in USD thousands. The time on the filing-detail page is Eastern.
ANNUAL = {
    "0001711279-26-000016": ("KRYS", "Delaware", "krys-20251231.htm", 389130, 23049, 1333794,
                            "2026-02-17T07:05:57"),
    "0001759425-26-000013": ("MIRM", "Delaware", "mirm-20251231.htm", 521312, 100240, 842813,
                            "2026-02-25T16:28:15"),
    "0001635088-26-000061": ("ROIV", "Bermuda", "roiv-20260331.htm", 8260, 1285, 5708687,
                            "2026-05-20T07:17:14"),
}


def filings_snapshot(rows):
    latest_by_key, filings_by_cik = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik in {r["issuer_cik_candidate"] for r in rows}:
            filings_by_cik[cik] = {}
            if cik.isdigit() and int(cik):
                try:
                    filings_by_cik[cik] = sec_filings(book, cik.zfill(10), "2024", "2026")
                except KeyError:
                    pass
    wanted = {}
    for row in rows:
        cik = row["issuer_cik_candidate"]
        key = row["month"], row["security_id"]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        latest, same_day = anchor(filings_by_cik[cik], cutoff, row["month_end"])
        end = max(latest, default="")
        acc, filing = latest.get(end, ("", None))
        latest_by_key[key] = (acc, filing, any(f[1] >= end for _, f in same_day))
        if filing:
            wanted[acc] = (int(cik), filing[0], month_end(end))
    metadata = {}
    for path in sorted((RAW / "fsds").glob("202[4-6]q?.zip")):
        with ZipFile(path) as archive:
            for line in records(archive, "sub.txt"):
                acc = line["adsh"]
                identity = int(line["cik"]), line["form"], line["period"]
                if wanted.get(acc) == identity:
                    item = (line["countryinc"], line["stprinc"], line["countryba"])
                    if acc in metadata and metadata[acc] != item:
                        raise ValueError(f"Conflicting original incorporation metadata: {acc}")
                    metadata[acc] = item
    return latest_by_key, filings_by_cik, metadata


def main():
    require_external_output(OUT)
    rows, features_sha = read_input(2026)
    expanded, receipt = bound_rows(
        ("2026自定义主表逐股补证", "2026自定义主表覆盖"), "evidence_sha256"
    )
    baseline, prior = bound_rows(
        ("2026原报与SEC申报逐股对照", "2026原报与SEC申报覆盖"), "evidence_sha256"
    )
    face, face_receipt = bound_rows(
        ("2026未核毛利主表字段逐股定位", "2026未核毛利主表字段覆盖"), "sha256"
    )
    if (receipt["frozen_rule_sha256"] != sha(RULE_FILE)
            or prior["prior_feature_sha256"] != features_sha
            or receipt["bound_baseline_sha256"] != prior["evidence_sha256"]
            or receipt["bound_face_sha256"] != face_receipt["sha256"]):
        raise ValueError("Evidence versions do not match")
    master_path = Path(INPUTS["datasets"]["security_master"])
    with master_path.open(encoding="utf-8-sig", newline="") as stream:
        master = {r["security_id"]: r for r in csv.DictReader(stream)}
    timely, filings_by_cik, metadata = filings_snapshot(rows)
    panel, counts = [], defaultdict(Counter)
    pre_cutoff_checks = 0
    for row in rows:
        key = row["month"], row["security_id"]
        acc, filing, same_day = timely[key]
        item = expanded[key]
        native = master[row["security_id"]]
        country, state, business = metadata.get(acc, ("", "", ""))
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        supporting = item["filing_accessions"].split("|") if item["new_ratio_candidate"] == "True" else []
        issuer_filings = filings_by_cik[row["issuer_cik_candidate"]]
        if supporting:
            assert acc in supporting and not same_day
            assert all(issuer_filings[a][3] < cutoff and
                       issuer_filings[a][2] < cutoff.astimezone(NY).date().isoformat() for a in supporting)
            pre_cutoff_checks += 1
        annual = ANNUAL.get(acc) if supporting == [acc] else None
        source, address, gross, assets, index = "", "", None, None, ""
        if annual:
            ticker, address, filename, sales, cost, assets, accepted = annual
            gross = sales - cost
            assert ticker == row["ticker"] == native["ticker"]
            assert native["current_company_cik_candidate"] == row["issuer_cik_candidate"]
            assert Fraction(gross, assets) == Fraction(item["expanded_face_ratio_candidate"])
            assert datetime.fromisoformat(accepted).replace(tzinfo=NY) == filing[3]
            folder = f"https://www.sec.gov/Archives/edgar/data/{int(row['issuer_cik_candidate'])}/{acc.replace('-', '')}"
            source, index = f"{folder}/{filename}", f"{folder}/{acc}-index.htm"
        monthly = counts[key[0]]
        monthly["roster"] += 1
        prior_row = baseline[key]
        has_old_lead = (
            bool(row["momentum"])
            and prior_row["public_sources_conflict"] == "False"
            and prior_row["disagrees_with_public"] == "False"
            and (prior_row["official_ratio"] or prior_row["archive_ratio_candidate"]
                 or face.get(key, {}).get("filing_section_status") in FIELD_LEADS)
        )
        monthly["prior_union_led_rows"] += bool(has_old_lead)
        if country and country != "US" and not same_day:
            monthly["timely_non_us_incorporation_field"] += 1
            monthly["prior_union_rows_with_non_us_incorporation_flag"] += bool(has_old_lead)
        if not country or same_day:
            monthly["incorporation_field_not_resolved"] += 1
        if annual:
            monthly["annual_primary_amounts_and_cover_match"] += 1
        panel.append({
            "month": key[0], "security_id": key[1], "ticker": row["ticker"], "cutoff_utc": row["cutoff_utc"],
            "vendor_category": native["category"], "vendor_location": native["location"],
            "candidate_issuer_cik": row["issuer_cik_candidate"], "sec_latest_accession": acc,
            "sec_period_end": filing[1] if filing else "", "sec_filing_date": filing[2] if filing else "",
            "sec_acceptance_utc": filing[3].isoformat() if filing else "",
            "incorporation_country_in_sub": country, "incorporation_state_in_sub": state,
            "business_address_country_in_sub": business, "same_day_filing_unresolved": same_day,
            "candidate_pre_cutoff_accessions": "|".join(supporting), "checked_original_cover_jurisdiction": address,
            "checked_annual_gross_usd_thousands": gross, "checked_annual_assets_usd_thousands": assets,
            "checked_original_annual_report": source, "checked_original_filing_index": index,
        })
    for month, monthly in counts.items():
        if monthly["prior_union_led_rows"] != receipt["months"][month]["optimistic_vendor_face_union"]:
            raise ValueError(f"Candidate union differs from prior evidence in {month}")
        monthly["prior_union_less_flagged_at_original_400_seats"] = (
            monthly["prior_union_led_rows"] - monthly["prior_union_rows_with_non_us_incorporation_flag"]
        )
    report = {
        "rows": len(panel), "outcomes_read": False, "frozen_rule_sha256": sha(RULE_FILE),
        "expanded_sha256": receipt["evidence_sha256"], "security_master_sha256": sha(master_path),
        "candidate_rows_with_pre_cutoff_accessions": pre_cutoff_checks, "months": dict(sorted(counts.items())),
        "scope": "Incorporation, ordinary-share class, historical listing, and vendor classification are distinct. "
                 "Flags diagnose the existing roster; they do not change the frozen eligibility or validate arrival time. "
                 "The subtraction is a sensitivity of the original 400 seats without replacement, not a new eligible roster.",
    }
    with TemporaryDirectory(prefix=".issuer-cover-", dir=OUT) as d:
        output = OUT / "2026历史证券资格与财报封面逐股复核.csv"
        summary = OUT / "2026历史证券资格与财报封面覆盖.json"
        temporary = Path(d)
        write_csv(temporary / output.name, sorted(panel, key=lambda r: (r["month"], r["security_id"])))
        report["evidence_sha256"] = sha(temporary / output.name)
        (temporary / summary.name).write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        (temporary / output.name).replace(output)
        (temporary / summary.name).replace(summary)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
