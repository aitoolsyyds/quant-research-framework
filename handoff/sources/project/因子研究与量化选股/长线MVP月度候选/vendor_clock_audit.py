"""Separate vendor update dates from the actual download and the SEC filing clock."""

from collections import Counter, defaultdict
from datetime import date, datetime
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from custom_gross_audit import FIELD_LEADS, bound_rows
from fiscal_clock import NY
from fsds_coverage import OUT, POLICY, RULE_FILE, require_external_output, sha, write_csv
from vendor_filing_bridge import SOURCE


def date_status(row, cutoff):
    if not row["archive_ratio_candidate"]:
        return "NO_ARCHIVE_CANDIDATE", None
    updates = row["vendor_lastupdated"].split("|")
    dates = row["filing_days"].split("|")
    if len(updates) != len(dates) or len(updates) != len(row["original_accessions"].split("|")):
        raise ValueError("Vendor rows and original filings do not align")
    if not all(updates):
        return "UPDATE_DATE_MISSING", None
    originals = [date.fromisoformat(v) for v in dates]
    revisions = [date.fromisoformat(v) for v in updates]
    last = max(revisions)
    if any(u < f for u, f in zip(revisions, originals, strict=True)):
        return "UPDATE_PRECEDES_FILING_NEEDS_REVIEW", last
    if last > cutoff:
        return "UPDATED_AFTER_CUTOFF", last
    if last == cutoff:
        return "UPDATED_ON_CUTOFF_DAY", last
    return "ALL_UPDATES_BEFORE_CUTOFF_DAY", last


def main():
    require_external_output(OUT)
    baseline, prior = bound_rows(
        ("2026原报与SEC申报逐股对照", "2026原报与SEC申报覆盖"), "evidence_sha256"
    )
    faces, face_report = bound_rows(
        ("2026未核毛利主表字段逐股定位", "2026未核毛利主表字段覆盖"), "sha256"
    )
    numeric, numeric_report = bound_rows(
        ("2026自定义主表逐股补证", "2026自定义主表覆盖"), "evidence_sha256"
    )
    if (prior["unchanged_rule"] != sha(RULE_FILE) or prior["vendor_snapshot_sha256"] != sha(SOURCE)
            or face_report["baseline_evidence_sha256"] != prior["evidence_sha256"]
            or numeric_report["bound_baseline_sha256"] != prior["evidence_sha256"] or baseline.keys() != numeric.keys()):
        raise ValueError("Snapshot, coverage or frozen rule binding differs")
    download = SOURCE.parents[1] / "download_manifest.json"
    acquisition = [r for r in json.loads(download.read_text())["tables"] if r.get("table") == "fundamentals"]
    if len(acquisition) != 1:
        raise ValueError("Cannot bind a single fundamentals acquisition")
    captured = datetime.fromisoformat(acquisition[0]["completed_at"])
    months, scopes, result = defaultdict(Counter), defaultdict(Counter), []
    for key, row in sorted(baseline.items()):
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        status, maximum = date_status(row, cutoff.astimezone(NY).date())
        in_pool = row["momentum_present"] == "True" and row["public_sources_conflict"] == "False"
        public = bool(row["official_ratio"])
        extra = in_pool and not public and bool(row["archive_ratio_candidate"])
        eligible_public = in_pool and public
        scenario = in_pool and row["disagrees_with_public"] == "False"
        face = faces.get(key, {}).get("filing_section_status") in FIELD_LEADS
        direct = numeric[key]["new_ratio_candidate"] == "True"
        dated_extra = extra and status == "ALL_UPDATES_BEFORE_CUTOFF_DAY"
        counters = months[key[0]]
        counters["roster"] += 1
        counters["public_arithmetic"] += eligible_public
        counters["vendor_without_public"] += extra
        counters["original_union"] += scenario and (public or extra or face)
        counters["early_vendor_or_public_face_scenario"] += scenario and (public or dated_extra or face)
        counters["public_and_new_direct_numeric"] += eligible_public or direct
        if extra:
            scopes["vendor_without_public"][status] += 1
        elif eligible_public and row["archive_ratio_candidate"]:
            label = "vendor_matches_public" if row["disagrees_with_public"] == "False" else "vendor_differs_from_public"
            scopes[label][status] += 1
        result.append({
            "month": key[0], "security_id": key[1], "ticker": row["ticker"], "cutoff_utc": row["cutoff_utc"],
            "filing_days": row["filing_days"], "vendor_update_dates": row["vendor_lastupdated"],
            "latest_vendor_update_date": maximum, "vendor_update_clock_status": status,
            "vendor_extra_without_public": extra, "vendor_arithmetic_with_public_available": eligible_public,
            "face_field_lead_already_identified": face, "direct_original_values_reconstructed": direct,
            "archive_receipt_before_cutoff": captured <= cutoff,
        })
    for m, counters in months.items():
        if counters["original_union"] != numeric_report["months"][m]["optimistic_vendor_face_union"]:
            raise ValueError(f"Old candidate scenario differs for {m}")
        target = math.ceil(POLICY["minimum_scoreable_fraction"] * counters["roster"])
        counters["gap_in_early_vendor_or_public_face_scenario"] = max(
            0, target - counters["early_vendor_or_public_face_scenario"]
        )
    if len(result) != 3600 or any(r["archive_receipt_before_cutoff"] for r in result):
        raise ValueError("Unexpected verification period or snapshot timing")
    report = {
        "rows": len(result), "frozen_rule_sha256": sha(RULE_FILE), "outcomes_read": False,
        "source_panel_sha256": prior["evidence_sha256"], "vendor_snapshot_sha256": prior["vendor_snapshot_sha256"],
        "vendor_download_manifest_sha256": sha(download), "download_completed_utc": captured.isoformat(),
        "months": dict(months), "update_date_statuses": dict(scopes),
        "months_meeting_gate_in_early_vendor_or_public_face_scenario": sum(
            r["gap_in_early_vendor_or_public_face_scenario"] == 0 for r in months.values()
        ),
        "assessment": "A later update does not prove the numeric value changed. An earlier last-update date "
                      "does not prove live delivery. The calendar-date sensitivity leaves the frozen rule unchanged.",
        "date_definitions": "https://sharadar.com/docs/fundamentals",
    }
    with TemporaryDirectory(prefix=".vendor-clock-", dir=OUT) as work:
        panel = Path(work) / "2026供应商档案时点逐股核查.csv"
        summary = Path(work) / "2026供应商档案时点覆盖.json"
        write_csv(panel, result)
        report["evidence_sha256"] = sha(panel)
        summary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        summary.replace(OUT / summary.name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
