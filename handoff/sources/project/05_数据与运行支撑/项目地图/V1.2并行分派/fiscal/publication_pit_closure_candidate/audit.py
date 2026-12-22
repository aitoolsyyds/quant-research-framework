"""Offline field-level publication audit for a fixed seven-case fiscal sample."""

from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction
import gzip
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from urllib.parse import parse_qs, urlsplit
from zipfile import ZipFile

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
PROVIDER = FACTOR / "研究数据/Sharadar全历史_2026-12-01"
SEC = FACTOR / "研究数据/云端归档_2026-11-30/staging_raw"
EXPECTED = FACTOR / "本地自动流水线_2026-12-03/adapters/author_rule_v2/expected_2019.json"
TAG = {"assetsc": "AssetsCurrent", "liabilitiesc": "LiabilitiesCurrent"}
CASES = {"201910": {"110417", "110690", "110865", "198116"},
         "201911": {"110690", "110865", "198116"}}
RAW_PARQUET = PROVIDER / "clean/fundamentals.parquet"
SOURCES = PROVIDER / "download_manifest.json"
LINEAGE = PROVIDER / "dedup_manifest.json"
IDENTITIES = PROVIDER / "clean/tickers.parquet"
FORM = {"10-Q", "10-K", "10-Q/A", "10-K/A", "S-1", "S-1/A", "424B3", "424B4", "8-K", "8-K/A"}


def no_mutation(event, args):
    if event in {"fcntl.flock", "fcntl.lockf"} or event.startswith("socket."):
        raise PermissionError("offline reader does not use locks or networking")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.name in {"v12-heavy.lock", "export.lock", "验收记录.jsonl", "阶段进度百分比_当前.json",
                         "自动财报162阶段验收索引_v1.json"}:
            raise PermissionError("this audit does not open production locks or books")
        if not path.is_relative_to(HERE) and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("writes are confined to the private candidate directory")


sys.addaudithook(no_mutation)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        fingerprint = file_digest(stream, "sha256").hexdigest()
    return {"path": str(path.relative_to(ROOT)), "bytes": path.stat().st_size, "sha256": fingerprint}


def selected_rows():
    expectations = read(EXPECTED)["months"]
    for month, sample in CASES.items():
        month_ref = expectations[month]["expected_rows"]
        expected = Path(month_ref["path"])
        assert pin(expected)["sha256"] == month_ref["sha256"]
        with gzip.open(expected, "rt", encoding="utf-8") as stream:
            candidates = {row["security_id"].split(":")[1]: row for line in stream if
                          (row := json.loads(line))["source_id"] == "JKP-EXT251:ca_cl" and
                          row["security_id"].split(":")[1] in sample and row["state"] == "FINITE"}
        assert candidates.keys() == sample
        for key, row in sorted(candidates.items()):
            assert row["period_id"] == month and row["signal_available_at"] == expectations[month]["decision_at"]
            yield key, row


def verified_identities(ids):
    rows = pq.read_table(IDENTITIES, columns=["permaticker", "ticker", "name", "secfilings", "category"],
                         filters=[("permaticker", "in", sorted(ids)), ("table", "=", "fundamentals")]).to_pylist()
    result = {}
    for permaticker in sorted(ids):
        versions = [row for row in rows if row["permaticker"] == permaticker]
        ciks = {parse_qs(urlsplit(row["secfilings"]).query)["CIK"][0].zfill(10) for row in versions}
        assert len(ciks) == 1 and versions
        result[permaticker] = {"cik": next(iter(ciks)), "source_tickers": sorted({row["ticker"] for row in versions}),
                               "issuer": versions[0]["name"], "asset_class": versions[0]["category"]}
    return result


def original_field_input(fiscal, source):
    used = {row["requested_field"]: row for row in fiscal["used"] if row.get("requested_field") in TAG}
    assert set(used) == TAG.keys() and all(len(row["used_versions"]) == 1 and row["state"] == "VALID" for row in used.values())
    metadata = [row["used_versions"][0] for row in used.values()]
    first = metadata[0]
    assert all(first == other for other in metadata)
    rg, offset = first["raw_source_row_group"], first["raw_source_row_offset"]
    assert sum(source.metadata.row_group(i).num_rows for i in range(rg)) + offset == first["ordinal"]
    desc = first["source_key_locator"]
    native = source.read_row_group(rg, columns=["ticker", "dimension", "date", "reportperiod", "lastupdated", *TAG],
                                  use_threads=False).slice(offset, 1).to_pylist()[0]
    assert fiscal["security_id"] == first["decoded_native_id"]
    assert [native[field] for field in ("ticker", "dimension", "date", "reportperiod")] == [
        desc[field] for field in ("k0", "k1", "k2", "k3")]
    assert native["date"] == first["filing_day"]
    assert Fraction(native["assetsc"]) / Fraction(native["liabilitiesc"]) == Fraction(fiscal["raw_exact"])
    return first, used, native


def member(archive, name):
    info = archive.getinfo(name)
    assert info.file_size <= 32 * 2**20
    raw = archive.read(info)
    return json.loads(raw), {"archive": str(Path(archive.filename).relative_to(ROOT)), "member": name,
                             "bytes": len(raw), "sha256": sha256(raw).hexdigest(), "zip_crc32": f"{info.CRC:08x}"}


def public_evidence(submissions, facts, native, cutoff):
    recent = submissions["filings"]["recent"]
    fields = ("accessionNumber", "form", "filingDate", "reportDate", "acceptanceDateTime", "primaryDocument")
    filings = {recent["accessionNumber"][n]: {col: recent[col][n] for col in fields}
               for n in range(len(recent["accessionNumber"]))}
    found = {}
    for raw_field, tag in TAG.items():
        units = facts["facts"].get("us-gaap", {}).get(tag, {}).get("units", {}).get("USD", [])
        matches = {}
        for row in units:
            filing = filings.get(row["accn"])
            if not (row.get("end") == native["reportperiod"] and Decimal(row["val"]) == Decimal(native[raw_field])
                    and filing and filing["acceptanceDateTime"] and filing["form"] in FORM
                    and datetime.fromisoformat(filing["acceptanceDateTime"]) <= datetime.fromisoformat(cutoff)):
                continue
            matches[row["accn"]] = filing
        found[raw_field] = matches
    same_accessions = set.intersection(*(set(values) for values in found.values()))
    same_day = [accn for accn in same_accessions if filings[accn]["filingDate"] == native["date"]
                and filings[accn]["reportDate"] == native["reportperiod"]]
    same_date = [record for record in filings.values() if record["filingDate"] == native["date"]
                 and record["form"] in FORM]
    return found, sorted(same_accessions), sorted(same_day), sorted(same_date, key=lambda r: r["acceptanceDateTime"])


def timing_gaps(cutoff, vendor_available_at, project_received_at):
    gaps = []
    if vendor_available_at is None:
        gaps.append("NO_VENDOR_CONTEMPORANEOUS_AVAILABILITY_RECEIPT")
    if project_received_at is None:
        gaps.append("NO_PROJECT_CONTEMPORANEOUS_INTAKE_RECEIPT")
    if vendor_available_at and project_received_at:
        available, received, deadline = map(datetime.fromisoformat, (vendor_available_at, project_received_at, cutoff))
        if not available <= received <= deadline:
            gaps.append("VENDOR_AND_PROJECT_CLOCKS_OUTSIDE_DECISION_ORDER")
    return gaps


def gap_rows(fiscal, native, used, identity, edgar, receipts, source_download):
    values, common, aligned, day_files = edgar
    case_status = ("SEC_REPORT_AND_BOTH_FIELDS_MATCH_VENDOR_DATE" if len(aligned) == 1 else
                   "SEC_FIELDS_MATCH_BUT_VENDOR_DATE_OR_REPORT_DIFFERS" if common else "SAME_DAY_FILING_FIELDS_UNBOUND")
    selected = values["assetsc"][aligned[0]] if len(aligned) == 1 else None
    fields = []
    for raw_field, tag in TAG.items():
        field_source = used[raw_field]
        assert fiscal["actual_published_at"] is None and fiscal["actual_available_at"] is None
        assert field_source["actual_published_at"] is None and field_source["actual_available_at"] is None
        assert not field_source["notice_locators"]
        vendor_ready = field_source["actual_available_at"]
        historic_intake = None
        gaps = timing_gaps(fiscal["signal_available_at"], vendor_ready, historic_intake)
        if not selected:
            gaps.insert(0, "SEC_VALUE_MATCH_NOT_BOUND_TO_VENDOR_VERSION" if common else "NO_EXACT_PUBLISHED_FIELD_BINDING")
        fields.append({"period": fiscal["period_id"], "security_id": fiscal["security_id"], "cik": identity["cik"],
                       "ticker": native["ticker"], "dimension": native["dimension"], "reportperiod": native["reportperiod"],
                       "field": raw_field, "sec_us_gaap_tag": tag, "source_value_usd": native[raw_field],
                       "vendor_date_key": native["date"], "vendor_lastupdated_date": native["lastupdated"],
                       "modeled_availability_at": field_source["native_assumed_available_at"],
                       "decision_cutoff": fiscal["signal_available_at"],
                       "confirmed_edgar_acceptance_for_matching_report": selected["acceptanceDateTime"] if selected else None,
                       "same_value_edgar_file_references": sorted(values[raw_field].values(),
                                                              key=lambda row: row["acceptanceDateTime"]),
                       "actual_vendor_available_at": vendor_ready, "actual_contemporaneous_project_received_at": historic_intake,
                       "later_project_snapshot_download_completed_at": source_download["completed_at"],
                       "earliest_issuer_release_at": None, "strict_pit_pass": not gaps, "gap_codes": gaps})
    return {"period": fiscal["period_id"], "security_id": fiscal["security_id"], "ticker": native["ticker"],
            "filing_date_used": native["date"], "decision_clock": fiscal["signal_available_at"],
            "cutoff_qualification": case_status, "source_version": fiscal["source_version"],
            "project_formula_version": fiscal["project_version"], "ratio_replayed_exact": fiscal["raw_exact"],
            "same_field_report_accessions": common, "same_day_accessions": day_files,
            "accepted_exact_field_report": selected, "source_row_locator": receipts, "fields": fields}


def run():
    frozen = list(selected_rows())
    ciks = verified_identities({perm for perm, row in frozen})
    source_manifest = read(SOURCES)
    source_download, = [row for row in source_manifest["tables"] if row["table"] == "fundamentals"]
    assert source_manifest["credential_included"] is False
    lineage, = [row for row in read(LINEAGE)["tables"] if row["table"] == "fundamentals"]
    source = pq.ParquetFile(RAW_PARQUET)
    public_inputs, cases = {}, []
    with ZipFile(SEC / "submissions.zip") as submissions, ZipFile(SEC / "companyfacts.zip") as companyfacts:
        for perm, fiscal in frozen:
            identity = ciks[perm]
            cik = identity["cik"]
            if cik not in public_inputs:
                name = f"CIK{cik}.json"
                filed, filed_pin = member(submissions, name)
                facts, facts_pin = member(companyfacts, name)
                assert str(filed["cik"]).zfill(10) == str(facts["cik"]).zfill(10) == cik
                public_inputs[cik] = (filed, facts, filed_pin, facts_pin)
            filed, facts, filed_pin, facts_pin = public_inputs[cik]
            coordinate, used, raw = original_field_input(fiscal, source)
            proof = public_evidence(filed, facts, raw, fiscal["signal_available_at"])
            anchor = {"file": str(RAW_PARQUET.relative_to(ROOT)), "frozen_file_manifest_sha256": lineage["parquet_sha256"],
                      "row_group": coordinate["raw_source_row_group"], "offset": coordinate["raw_source_row_offset"],
                      "physical_ordinal": coordinate["ordinal"], "filings": filed_pin, "companyfacts": facts_pin}
            cases.append(gap_rows(fiscal, raw, used, identity, proof, anchor, source_download))
    fields = [field for case in cases for field in case["fields"]]
    assert len(fields) == 14 and len(cases) == 7
    assert timing_gaps("2019-11-01T20:00:01+00:00", "2019-08-13T23:55:37Z", source_download["completed_at"]) == [
        "VENDOR_AND_PROJECT_CLOCKS_OUTSIDE_DECISION_ORDER"]
    return {"status": "SEC_DISCLOSURE_PARTLY_PROVED_STRICT_CONTEMPORANEOUS_PIT_OPEN",
            "audit_time": datetime.now(timezone.utc).isoformat(), "origin_scope": str(EXPECTED.relative_to(ROOT)),
            "sample_design": {"201910": sorted(CASES["201910"]), "201911": sorted(CASES["201911"]),
                             "formula": "JKP-EXT251:ca_cl", "native_version_policy_unchanged": True},
            "count_by_case": dict(Counter(case["cutoff_qualification"] for case in cases)),
            "field_checks": len(fields), "field_strict_pit_passes": sum(row["strict_pit_pass"] for row in fields),
            "matched_exact_regulatory_field_reports": sum(row["confirmed_edgar_acceptance_for_matching_report"] is not None
                                                         for row in fields),
            "source_raw_download_record": {"manifest": pin(SOURCES), "table": source_download["table"],
                                           "completed_at": source_download["completed_at"], "sha256": source_download["sha256"]},
            "local_member_proofs": {key: list(value[2:]) for key, value in public_inputs.items()},
            "cases": cases, "gap_counts": dict(Counter(gap for row in fields for gap in row["gap_codes"])),
            "next_order": ["Resolve exact source-to-disclosure identity where date or field binding is absent.",
                           "Get archived licensed vendor version delivery or availability receipt for that exact key.",
                           "Get contemporaneous project intake receipt and verify it against the decision cutoff.",
                           "Recheck each underlying field and rerun strict PIT only where all proofs agree."],
            "received_after_cutoff_is_not_historical_intake": True, "production_writes": 0, "network_calls": 0}


if __name__ == "__main__":
    work = Path(mkdtemp(prefix="audit-", dir=HERE))
    proof = run()
    with (work / "RESULT.json").open("x", encoding="utf-8") as f:
        json.dump(proof, f, ensure_ascii=False, indent=2)
        f.write("\n")
    with (work / "FIELD_GAPS.csv").open("x", encoding="utf-8", newline="") as f:
        columns = ["period", "security_id", "ticker", "field", "source_value_usd", "vendor_date_key", "decision_cutoff",
                   "confirmed_edgar_acceptance_for_matching_report", "actual_vendor_available_at",
                   "actual_contemporaneous_project_received_at", "later_project_snapshot_download_completed_at",
                   "strict_pit_pass", "gap_codes"]
        output = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        output.writeheader()
        for case in proof["cases"]:
            for row in case["fields"]:
                output.writerow(row | {"gap_codes": "|".join(row["gap_codes"])})
    print(work / "RESULT.json")
