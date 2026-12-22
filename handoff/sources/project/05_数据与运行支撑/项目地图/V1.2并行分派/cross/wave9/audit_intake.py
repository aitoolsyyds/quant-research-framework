"""Bounded, offline reverse trace for D88 qualifications and observable receipt times."""
import argparse
from collections import Counter
import csv
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import io
import json
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile

import numpy as np

HERE = Path(__file__).resolve().parent
LANE = HERE.parent
W8 = LANE / "wave8"
SPEC = spec_from_file_location("wave8_clock", W8 / "replay.py")
w8 = module_from_spec(SPEC)
SPEC.loader.exec_module(w8)
w7 = w8.prior
frozen = w8.frozen_tools
DATA = frozen.FACTORS / "研究数据"
CLOUD = DATA / "云端归档_2026-11-30"
STAGING = CLOUD / "staging_raw"
PROVIDER = DATA / "Sharadar全历史_2026-12-01"
KEG_CIK = "0000318996"
KEG_10Q = "0000318996-15-000022"
QUARTERS = ("2015q4", "2016q1", "2016q2", "2016q3", "2016q4", "2017q1")
INTAKE_FIELDS = {"actual_ingested_at", "ingested_at", "received_at", "actual_received_at", "receipt_at",
                 "consumed_at", "source_received_at", "provider_received_at", "first_ingested_at"}


def checked_delivery(wave, name):
    result = frozen.tracked(LANE / wave / "RESULT.json")
    selected, = [item for item in result["deliverables"] if Path(item["path"]).name == name]
    return w7.read(frozen.verify(selected))


def anchors(v7, v8):
    indexed = {}
    securities = {}

    def add(case, accession, url, time):
        cik = re.search(r"/data/(\d+)/", url)[1].zfill(10)
        row = indexed.setdefault(accession, {"urls": [], "url_cik": cik, "expected_acceptance": time})
        assert row["url_cik"] == cik and datetime.fromisoformat(row["expected_acceptance"]) == datetime.fromisoformat(time)
        if url not in row["urls"]:
            row["urls"].append(url)
        securities[case]["accessions"].add(accession)

    for row in v7["cases"].values():
        case = str(row["native"])
        item = row["source_rows"]["master_line"]["observed"]
        securities[case] = {"native": int(case), "ticker": row["ticker"], "cusips": item["cusips"].split(),
                            "master_firstadded": item["firstadded"], "master_lastupdated": item["lastupdated"],
                            "accessions": set()}
        for name in row["evidence_files"]:
            source = v7["sources"][name]
            if source["accession"]:
                add(case, source["accession"], source["url"], source["sec_accepted_at"])
    shared = v8["source_table"]
    for tk, row in v8["cases"].items():
        case = row["native"].split(":")[1]
        item = row["frozen"]["source_rows"]["master_line"]["observed"]
        securities[case] = {"native": int(case), "ticker": tk, "cusips": [row["historical_us_cusip"]],
                            "master_firstadded": item["firstadded"], "master_lastupdated": item["lastupdated"],
                            "accessions": set()}
        for key in ("annual", "closest_6k"):
            item = row["issuer_sources"][key]
            filing = item["filing"]
            add(case, filing["accessionNumber"], item["body"]["url"], filing["acceptanceDateTime"])
        add(case, shared["accession"], shared["xml"]["url"], shared["01"]["accepted_at"])
    for row in securities.values():
        row["accessions"] = sorted(row["accessions"])
    assert len(securities) == 14 and len(indexed) == 33
    return indexed, securities


def unzip_bytes(archive, names):
    argv = ["/usr/bin/unzip", "-p", str(archive), *names]
    result = subprocess.run(argv, capture_output=True, check=True)
    assert not result.stderr and result.stdout
    return result.stdout, {"argv": argv, "exit_code": result.returncode,
                           "expanded_selected_member_bytes": len(result.stdout),
                           "selected_stream_sha256": sha256(result.stdout).hexdigest()}


def accessions_in_submissions(seeds, path):
    ciks = {row["url_cik"] for row in seeds.values()} | {KEG_CIK}
    data, command = unzip_bytes(path, [f"CIK{cik}.json" for cik in sorted(ciks)])
    input_text = data.decode("utf-8")
    decoder = json.JSONDecoder()
    cursor = 0
    issuers = {}
    found = {}
    member_pins = {}

    def owner_rows(cik, member, filing):
        for i, accession in enumerate(filing["accessionNumber"]):
            if accession in seeds or (cik == KEG_CIK and accession == KEG_10Q):
                values = {key: filing[key][i] for key in (
                    "acceptanceDateTime", "filingDate", "form", "reportDate", "primaryDocument")}
                found.setdefault(accession, []).append({
                    "cik_member": cik, "member": member, "row_index_zero_based": i, **values})
        assert not set(filing) & INTAKE_FIELDS

    while cursor < len(input_text):
        rest = input_text[cursor:]
        cursor += len(rest) - len(rest.lstrip())
        if cursor == len(input_text):
            break
        start = cursor
        item, cursor = decoder.raw_decode(input_text, cursor)
        cik = item["cik"].zfill(10)
        assert cik in ciks and cik not in issuers
        member = f"CIK{cik}.json"
        issuers[cik] = item
        frame = input_text[start:cursor].encode("utf-8")
        member_pins[member] = {"json_object_bytes": len(frame), "sha256_excludes_any_inter_member_whitespace": sha256(frame).hexdigest()}
        owner_rows(cik, member, item["filings"]["recent"])
    assert set(issuers) == ciks

    missing = set(seeds) - found.keys()
    split_commands = []
    shards = {}
    for accession in sorted(missing):
        seed = seeds[accession]
        cik = seed["url_cik"]
        day = datetime.fromisoformat(seed["expected_acceptance"]).astimezone(w7.NY).date().isoformat()
        for file in issuers[cik]["filings"]["files"]:
            if file["filingFrom"] <= day <= file["filingTo"]:
                member = file["name"]
                if member not in shards:
                    frame, cmd = unzip_bytes(path, [member])
                    member_pins[member] = {"member_bytes": len(frame), "sha256": sha256(frame).hexdigest()}
                    split_commands.append(cmd)
                    shards[member] = json.loads(frame)
                    owner_rows(cik, member, shards[member])
    assert set(seeds) | {KEG_10Q} == set(found)
    for accession, row in seeds.items():
        for match in found[accession]:
            assert datetime.fromisoformat(match["acceptanceDateTime"]) == datetime.fromisoformat(row["expected_acceptance"])
    return found, member_pins, [command, *split_commands]


def quarterly_submissions(seeds):
    audit = {}
    found = {}
    for quarter in QUARTERS:
        path = STAGING / f"F1_SEC_{quarter}.zip"
        with ZipFile(path) as package:
            info = package.getinfo("sub.txt")
            frame = package.read(info)
        records = csv.DictReader(io.TextIOWrapper(io.BytesIO(frame), encoding="utf-8"), delimiter="\t")
        assert not set(records.fieldnames) & INTAKE_FIELDS
        audit[quarter] = {"archive": str(path), "member": info.filename, "member_uncompressed_bytes": info.file_size,
                          "member_sha256": sha256(frame).hexdigest(), "zip_member_crc32": f"{info.CRC:08x}",
                          "zip_member_header_datetime_no_timezone": list(info.date_time), "columns": records.fieldnames}
        for line, row in enumerate(records, start=2):
            if row["adsh"] in seeds or row["adsh"] == KEG_10Q:
                found.setdefault(row["adsh"], []).append({"quarter": quarter, "physical_line": line, **{
                    key: row[key] for key in ("adsh", "cik", "sic", "form", "period", "filed", "accepted")}})
    assert set(seeds) & found.keys() and KEG_10Q in found
    for accession, rows in found.items():
        if accession in seeds:
            expected = datetime.fromisoformat(seeds[accession]["expected_acceptance"])
            for row in rows:
                index_time = datetime.fromisoformat(row["accepted"]).replace(tzinfo=w7.NY)
                row["delta_to_sec_index_seconds"] = (index_time - expected).total_seconds()
                assert abs(row["delta_to_sec_index_seconds"]) <= 60
    return found, audit


def archive_registry():
    metadata = frozen.tracked(CLOUD / "final_cloud_inventory.json")["files"]
    objects = frozen.tracked(CLOUD / "archive_files.json")
    labels = {"submissions.zip", *(f"F1_SEC_{period}.zip" for period in QUARTERS)}
    local = {r["name"]: r for r in objects if r["name"] in labels}
    result = {}
    for row in metadata:
        name = row["title"]
        if name in labels:
            path = STAGING / name
            assert Path(local[name]["path"]) == path and row["size_matches_local"]
            assert path.stat().st_size == local[name]["bytes"] == int(row["size"])
            result[name] = {k: row[k] for k in ("title", "created_time", "modified_time", "size_matches_local")}
            result[name].update({"path": str(path), "bytes": int(row["size"]),
                                 "time_role": "Saved 2026 Drive creation receipt; not a historical source intake record."})
    assert set(result) == labels
    return result


def read_clock_files(seeds, securities):
    scopes = [frozen.ROOT / "01_投资目标与研究", frozen.BOARD / "research"]
    cmd = ["rg", "--files", "--max-filesize", "2M", "-g", "*.json",
           "-g", "!**/raw/**", "-g", "!**/captured/**", "-g", "!**/captured_basis/**",
           *map(str, scopes)]
    paths = sorted(Path(path) for path in subprocess.check_output(cmd, text=True).splitlines())
    assert paths
    identity = set(seeds) | {acc.replace("-", "") for acc in seeds} | {
        cusip for sec in securities.values() for cusip in sec["cusips"]} | {f"SHARADAR:{n}" for n in securities}
    match_identity = re.compile(r"(?<![0-9A-Z])(?:" + "|".join(map(re.escape, sorted(identity))) + r")(?![0-9A-Z])")
    identity_fields = {"permaticker", "native", "native_id", "security_id", "instrument_id"}
    inventory, containing, input_index = [], [], []
    for path in paths:
        raw = path.read_bytes()
        raw_sha = sha256(raw).hexdigest()
        input_index.append({"path": str(path), "bytes": len(raw), "sha256": raw_sha})
        body = raw.decode("utf-8")
        data = json.loads(body)
        raw_matches = set(match_identity.findall(body.upper()))
        dates = []

        def walk(value):
            if isinstance(value, list):
                for item in value:
                    walk(item)
            elif isinstance(value, dict):
                for key, item in value.items():
                    if key in identity_fields and str(item) in securities:
                        raw_matches.add(f"SHARADAR:{item}")
                    if key in INTAKE_FIELDS and isinstance(item, str):
                        try:
                            at = datetime.fromisoformat(item)
                        except ValueError:
                            continue
                        dates.append({"field": key, "timestamp": item, "timezone_explicit": at.utcoffset() is not None})
                    else:
                        walk(item)

        walk(data)
        if raw_matches or dates:
            entry = {"path": str(path), "sha256": raw_sha,
                     "exact_identity_tokens": sorted(raw_matches), "timestamp_fields": dates}
            inventory.append(entry)
        if raw_matches and dates:
            containing.append(entry)
    assert not containing, containing
    return {"command": cmd, "matched_metadata_files": len(paths), "metadata_read_index": input_index,
            "timestamp_or_identity_files": inventory,
            "files_with_both_identity_and_a_timestamp_field": containing,
            "scope_boundary": "Only project 01 and the existing isolated 05→01 research handoff JSON index, excluding raw capture payloads; technical and personal storage are outside this lookup."}


def provider_receipts(securities):
    replay_source = DATA / "Sharadar研究适用性审查_2026-12-01/derived/source_receipts_snapshot.json"
    binding_source = frozen.tracked(replay_source)
    official = {}
    for name in ("tickers", "actions", "events", "fundamentals"):
        prior = next(r for r in binding_source["sources"] if r["table"] == name)
        receipt = frozen.tracked(PROVIDER / "evidence" / f"{name}.json")
        assert all(prior[key] == receipt[key] for key in ("sha256", "bytes", "completed_at"))
        official[name] = {k: receipt[k] for k in ("requested_at", "completed_at", "sha256", "bytes")}
    docs = PROVIDER / "source_docs/docs_tickers.html"
    frozen.INPUTS[str(docs)] = frozen.record(docs)
    parser = frozen.ExtractText()
    parser.feed(docs.read_text())
    text = re.sub(r"\s+", " ", " ".join(parser.fragments))
    assert "Specifies the last date on which a record was updated" in text
    assert re.search(r"First Added Date\s+firstadded\s+date", text)
    day = "2017-01-31"
    return {"source_receipt_pin": str(replay_source), "tables": official,
            "provider_time_fields": {"firstadded": "Date-only master row admission metadata; no class-version or subscriber intake attached.",
                                      "lastupdated": "Date-only latest update of current provider row; no historical reader intake."},
            "master_rows_firstadded_after_cutoff": sorted(int(n) for n,r in securities.items()
                                                          if r["master_firstadded"] and r["master_firstadded"] > day),
            "master_rows_lastupdated_after_cutoff": sorted(int(n) for n,r in securities.items()
                                                            if r["master_lastupdated"] and r["master_lastupdated"] > day)}


def bounded_venue_followup(snapshot, rosters, submissions, d88_manifest):
    proof_dir = frozen.HANDOFF / "reference_pool_binary_invariance_proof_v1"
    release = frozen.tracked(proof_dir / "RELEASE.json")
    pins = {Path(pin["path"]).name: pin for pin in release["pins"]}
    proof = w7.read(frozen.verify(pins["PROOFS.json"]))
    source_links = w7.read(frozen.verify(pins["SOURCE_LINKS_AND_EMPTY_COUNTEREXAMPLES.json"]))
    proposal = w7.read(frozen.verify(pins["PROPOSED_POLICY_AND_SOURCE_RULES.json"]))
    assert proposal["scope"]["no_unreviewed_earlier_HISTORY_or_all_DAY_extension"]
    item, = (r for r in proof["records"] if r["native"] == 199074)
    links, = (r for r in source_links["links"] if r["native"] == 199074)
    assert item["certificate"]["values"] == ["NYSE", "NYSEMKT", "OTC"]
    i, = np.flatnonzero(rosters["native"] == 199074)
    security_id = "SHARADAR:199074"
    dates = ("HISTORY:201601", "HISTORY:201701")
    pairs = {}
    for r, entry in enumerate(snapshot["node_order"]):
        node = entry["node"]
        if node["key"] not in dates:
            continue
        day = node["date_key"]
        link, = [s["venue_source"] for s in links["segments"] if s["start_inclusive"] <= day < s["end_exclusive"]]
        segment, = [s for s in item["segments"] if s["start_inclusive"] <= day < s["end_exclusive"]]
        path = Path(link["source"])
        line = link["physical_line_start"]
        assert link["physical_line_end"] == line == rosters["exchange_line"][r,i]
        with path.open("rb") as handle:
            header = next(csv.reader([handle.readline().decode("utf-8-sig")]))
            raw = next(body for loc, body in enumerate(handle,start=2) if loc == line)
        assert sha256(raw).hexdigest() == link["raw_sha256"]
        values = dict(zip(header, next(csv.reader([raw.decode("utf-8")]))))
        assert values["security_id"] == security_id and values["exchange"] == segment["source_venue"]["exchange"]
        assert values["start_date"] <= day <= values["end_date_inclusive"]
        assert (rosters["state"][r,i],rosters["reason"][r,i]) == (2,8)
        assert segment["binary_predicate"] is False and (values["exchange"] == "NASDAQ") is False
        pairs[node["key"]] = {"node": node, "d88_node_index": r, "native_column_index": int(i),
                              "frozen_state": "UNKNOWN_EXCHANGE_CHAIN_CONFLICT", "original_counts": entry["counts"],
                              "actual_physical_source": link, "decoded_venue_row": values,
                              "source_bounded_non_nasdaq_candidate": True, "strict_change": 0}
    assert set(pairs) == set(dates)
    assert pairs["HISTORY:201601"]["decoded_venue_row"]["exchange"] == "NYSE"
    assert pairs["HISTORY:201701"]["decoded_venue_row"]["exchange"] == "OTC"
    assert submissions[KEG_10Q][0]["cik_member"] == KEG_CIK
    return {"security": security_id, "pairs": pairs, "source_event_conflict": item["original_chain_issues"],
            "possible_provider_venues": item["certificate"]["values"],
            "dated_primary_filing_lookup": {"accession": KEG_10Q, "local_submissions_match": submissions[KEG_10Q],
                "original_filing_candidate": "https://www.sec.gov/Archives/edgar/data/318996/000031899615000022/keg10-q9302015.htm",
                "archive_scope": "Only the submission index and F1 data row were read. The filing cover and any contemporaneous venue receipt remain to validate."},
            "next_requirement": "Adopt HISTORY-specific evidence with contemporaneous venue/CUSIP and actual intake, or retain frozen the venue conflict. Reviewed DELAYED certificate is not a HISTORY policy change.",
            "d88_release_status": d88_manifest["status"]}


def produce():
    previous7 = checked_delivery("wave7", "historical_replay.json")
    previous8 = checked_delivery("wave8", "historical_class_clock.json")
    seeds, securities = anchors(previous7, previous8)
    registry = archive_registry()
    found, member_pins, commands = accessions_in_submissions(seeds, STAGING / "submissions.zip")
    quarterly, quarters = quarterly_submissions(seeds)
    controller = frozen.tracked(frozen.D88 / "delivery_manifest.json")
    d88 = controller["members"]
    snapshot = w7.read(frozen.verify(d88["run_v1/premath_snapshot.json"]))
    ledger = frozen.verify(d88["run_v1/read_ledger.jsonl"])
    events = [json.loads(line) for line in ledger.read_text().splitlines()]
    observed_ledger = dict(Counter(item["status"] for item in events))
    assert observed_ledger["D88_COMPLETE"] == 1
    assert all(not (e.keys() & INTAKE_FIELDS) for e in events)
    state_doc = w7.read(frozen.verify(d88["run_v1/strict_same_provider_201801.json"]))
    strict, = [r for r in state_doc["rows"] if r["security_id"] == "SHARADAR:109765"
               and r["source_id"].endswith(":MeanRankRevGrowth")]
    assert strict["value_status"] == "HELD" and strict["raw_value"] is None
    assert strict["actual_available_at"] is strict["actual_published_at"] is None
    cutoffs = previous8["cutoffs"]
    phase_path = frozen.BOARD / "research/real_handoff.py"
    p1_path = frozen.BOARD.parent / "V1.2_P1共用测试包_1.0.0/verify.py"
    for path in (phase_path,p1_path,W8/"replay.py", LANE/"wave7/replay_history_201701.py", LANE/"wave6/patch_history_node.py"):
        frozen.INPUTS[str(path)] = frozen.record(path)
    phase = w7.load_module("real_01_for_archive", phase_path)
    for accession, seed in seeds.items():
        hit = found[accession][0]
        stamp = registry["submissions.zip"]["created_time"]
        seed["matched_frozen_public_archive"] = found[accession]
        seed["quarterly_f1_if_present"] = quarterly.get(accession, [])
        seed["actual_archive_verification"] = w8.test_clock(
            phase, accession, hit["acceptanceDateTime"], hit["filingDate"], [stamp], cutoffs)
        seed["actual_pre_2017_project_ingest"] = None

    actual = provider_receipts(securities)
    role = read_clock_files(seeds, securities)
    free = frozen.tracked(DATA / "免费获取试验_2026-11-30/download_manifest.json")
    free_dates = sorted(r["fetched_at_utc"] for r in free if r["source"] == "SEC")
    assert free_dates and all(date[:10] == "2026-11-30" for date in free_dates)
    roster_path = frozen.verify(d88["run_v1/premath_rosters.npz"])
    with np.load(roster_path, allow_pickle=False) as roster:
        assert len(roster["native"]) == len(set(roster["native"])) == 21052
        venue = bounded_venue_followup(snapshot, roster, found, controller)
    missing = {key: {"native": r["native"], "historical_cusips": r["cusips"],
                      "candidate_accessions": r["accessions"], "deadline_utc": cutoffs["roster"],
                      "minimum": "Contemporaneous intake/storage receipt by cut-off for same content version or independently bound equivalent, with UTC clock and hash."}
               for key,r in securities.items()}
    return {"status": "PASS_BOUNDED_ARCHIVE_REVERSE_TRACE_STRICT_HELD", "cutoffs":cutoffs,
            "case_index": securities, "33_accession_reverse_trace": seeds, "frozen_sec_index_matches": len(found) - 1,
            "quarterly_matches_from_33": len(seeds.keys() & quarterly.keys()), "unzip_runs": commands,
            "sec_archive_saved_transport_receipts": registry, "sec_submissions_member_pins": member_pins,
            "sec_quarterly_member_pins": quarters, "provider": actual, "01_05_receipt_search": role,
            "free_pilot_sec_fetch_times": free_dates, "frozen_d88_execution_read_ledger_statuses": observed_ledger,
            "supplemental_KEGX_HOLD": venue, "missing_intake": missing, "strict_census": previous8["original_strict_census"],
            "strict_factor_status": strict["value_status"], "strict_factor_reason": strict["reason"],
            "strict_new_receipts": 0, "strict_membership_changes": 0, "new_formal_key_count": 0,
            "local_metadata_and_code_pins": list(frozen.INPUTS.values())}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    result = produce()
    out = HERE / "intake_reverse_trace.json"
    if args.verify:
        assert result == w7.read(out)
    else:
        frozen.save(out,result)
    print(f"PASS 33/33 archived SEC accessions, {result['quarterly_matches_from_33']} F1 cross-checks, "
          f"{result['01_05_receipt_search']['matched_metadata_files']} 01/05 metadata files, "
          "0 contemporaneous intake receipts; 2 additional KEGX node observations; strict HELD")
