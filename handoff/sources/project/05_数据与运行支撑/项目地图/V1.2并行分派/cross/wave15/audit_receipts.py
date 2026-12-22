"""Read frozen HISTORY2 keys and matching receipt metadata, without changing eligibility."""
import argparse
import base64
from collections import Counter, defaultdict
from contextlib import closing
import csv
from datetime import date, datetime
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import sqlite3
import subprocess

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
BOARD = CROSS.parent
ROOT = BOARD.parents[2]
INDEX = HERE / "receipt_scope.json"
OUTPUT = HERE / "receipt_join.json"
SNAPSHOT = HERE / "receipt_metadata_observed.json.gz"
DATABASES = (
    BOARD / "research/wave14/run/research_receipts.sqlite3",
    BOARD / "research/wave15/moderator_canonical/state/feedback_receipts.sqlite3",
)
SOURCE_TABLES = ("tickers", "actions", "events", "fundamentals")
NATIVE = re.compile(r"(?<![A-Z0-9])SHARADAR:\d+(?![A-Z0-9])", re.I)
NATIVE_FIELDS = {"native", "native_id", "permaticker", "security_id", "score_security_id",
                 "instrument_id", "issuer_native_id"}
CUSIP_FIELDS = {"cusip", "cusips", "historical_cusip", "historical_us_cusip", "class_cusip"}
HISTORICAL_FIELDS = {"historical_project_ingestion_at", "contemporaneous_project_ingestion",
                     "historical_project_intake_at", "actual_ingested_at", "actual_received_at",
                     "first_ingested_at", "project_ingested_at", "source_received_at"}
RECEIPT_FIELDS = HISTORICAL_FIELDS | {"accepted_at", "received_at", "ingested_at", "receipt_at",
                                     "consumed_at", "source_archived_at", "database_received_at"}


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def pin(path, body):
    return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def pinned_body(record):
    path = Path(record["path"])
    body = path.read_bytes()
    assert all(pin(path, body)[field] == record[field] for field in ("path", "bytes", "sha256")), path
    return body


def clock(value):
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return dt if dt.utcoffset() is not None else None


def master_index(body, wanted):
    identities, all_cusips = {}, defaultdict(set)
    source = csv.DictReader(io.StringIO(body.decode("utf-8-sig"), newline=""))
    for row in source:
        native = row["security_id"]
        cusips = {value for value in (row["cusips"] or "").split() if re.fullmatch(r"[0-9A-Z]{9}", value)}
        for cusip in cusips:
            all_cusips[cusip].add(native)
        if native in wanted:
            assert native not in identities
            identities[native] = {"physical_csv_line": source.line_num, "ticker": row["ticker"],
                                  "firstadded": row["firstadded"] or None, "lastupdated": row["lastupdated"] or None,
                                  "cusips": sorted(cusips)}
    assert identities.keys() == wanted
    return identities, {k: sorted(v) for k, v in all_cusips.items() if v & wanted}


def content_clues(data, wanted, cusips):
    identities, clocks = [], []

    def inspect(item, pointer, field):
        if isinstance(item, dict):
            for key, value in item.items():
                inspect(value, f"{pointer}/{key}", key.lower())
            return
        if isinstance(item, list):
            for i, value in enumerate(item):
                inspect(value, f"{pointer}/{i}", field)
            return
        if field in RECEIPT_FIELDS:
            dt = clock(item)
            if dt is not None or field in HISTORICAL_FIELDS and item is None:
                clocks.append({"pointer": pointer, "field": field, "value": item,
                               "explicit_time": dt is not None,
                               "historical_field": field in HISTORICAL_FIELDS})
        if isinstance(item, str):
            matches = set(NATIVE.findall(item.upper())) & wanted
        else:
            matches = set()
        if field in NATIVE_FIELDS and str(item).isdigit() and f"SHARADAR:{item}" in wanted:
            matches.add(f"SHARADAR:{item}")
        for native in sorted(matches):
            identities.append({"pointer": pointer, "value": native, "possible_native_ids": [native],
                               "binding": "NATIVE_KEY"})
        if field in CUSIP_FIELDS and isinstance(item, str):
            for cusip in sorted(set(item.upper().split()) & cusips.keys()):
                owners = cusips[cusip]
                identities.append({"pointer": pointer, "value": cusip, "possible_native_ids": owners,
                                   "binding": "CUSIP_LOOKUP" if len(owners) == 1 else "CUSIP_AMBIGUOUS"})

    inspect(data, "", "")
    return identities, clocks


def intake_read(index, observed_bodies, wanted, cusips):
    matched, issues, native_db = [], [], []
    for entry in index["metadata"]:
        body = base64.b64decode(observed_bodies[entry["path"]], validate=True)
        assert pin(Path(entry["path"]), body) == entry
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError) as error:
            issues.append({**entry, "error": str(error)})
            continue
        identities, clocks = content_clues(data, wanted, cusips)
        if identities:
            matched.append({"file": entry, "identity_locators": identities, "clock_locators": clocks})
    for entry in index["databases"]:
        path = Path(entry["path"])
        for suffix in ("-wal", "-journal"):
            assert not path.with_name(path.name + suffix).exists(), path
        pinned_body(entry)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
            records = db.execute("SELECT kind,id,body,digest FROM portal_records ORDER BY kind,id").fetchall()
        rows = []
        for kind, key, body, digest in records:
            assert sha256(body.encode()).hexdigest() == digest
            data = json.loads(body)
            ids, clocks = content_clues(data, wanted, cusips)
            rows.append({"kind": kind, "id": key, "body_sha256": digest, "matched_worklist_identities": ids,
                         "clock_locators": clocks, "case_id": data.get("case_id"),
                         "decision_at": data.get("decision_at"), "score_security_id": data.get("score_security_id"),
                         "historical_project_ingestion_at": data.get("historical_project_ingestion_at")})
        pinned_body(entry)
        native_db.append({"database": entry, "rows": rows})
    return matched, native_db, issues


def qualification_and_finance(workq, workf, identities, nodes):
    output = []
    for group, work in (("QUALIFICATION", workq), ("FINANCIAL_ALREADY_ELIGIBLE", workf)):
        for row in work:
            item = identities[row["native"]]
            node = nodes[row["node"]]
            lag = nodes[f"HISTORY:{int(row['node'].split(':')[1]) - 100}"]
            observed_day = date.fromisoformat(node["date_key"])
            output.append({"group": group, "node": row["node"], "security_id": row["native"],
                           "before": "HELD", "after": "HELD",
                           "source_status": row.get("qualification_reason") or row["unresolved_reason"],
                           "roster_cutoff": node["known_at_model"], "finance_cutoff": node["asof_at"],
                           "lag_finance_cutoff": lag["asof_at"],
                           "firstadded_is_after_roster_day": date.fromisoformat(item["firstadded"]) > observed_day
                           if item["firstadded"] else None,
                           "row_lastupdated_is_after_roster_day": date.fromisoformat(item["lastupdated"]) > observed_day
                           if item["lastupdated"] else None,
                           "complete_input_for_fixed_rank_threshold": bool(row.get("candidate_ratio_exact"))})
    keys = {(row["node"], row["security_id"]) for row in output}
    assert len(keys) == len(output) == 2009
    return output


def prepare_index():
    command = ["rg", "--files", "--max-filesize", "2M", "-g", "*.json", "-g", "!**/raw/**",
               "-g", "!**/captured/**", "-g", "!**/captured_basis/**",
               str(ROOT / "01_投资目标与研究"), str(BOARD / "research")]
    paths = {Path(name) for name in subprocess.check_output(command, text=True).splitlines()}
    assert paths
    terminal_statuses = {"PASS", "ISSUES", "BLOCKED"}
    manifests, declarations, metadata = [], defaultdict(list), {}
    for path in sorted(paths):
        if path.name != "RESULT.json":
            continue
        body = path.read_bytes()
        receipt = json.loads(body)
        if receipt.get("status") not in terminal_statuses:
            continue
        manifests.append({**pin(path, body), "terminal_status": receipt["status"]})
        metadata[str(path)] = base64.b64encode(body).decode("ascii")
        for field in ("deliverables", "artifacts"):
            for entry in receipt.get(field, ()):
                if not isinstance(entry, dict) or not (entry.get("path") and entry.get("sha256")):
                    continue
                target = (ROOT / entry["path"]).resolve()
                if target.is_relative_to(path.parent):
                    declarations[target].append({"receipt": str(path), "sha256": entry["sha256"],
                                                 "bytes": entry.get("bytes")})
    files, excluded, unavailable, bindings = [], [], [], {}
    for path in sorted(paths):
        announced = declarations[path]
        if not announced:
            excluded.append({"path": str(path), "reason": "NO_ARTIFACT_DIGEST_IN_TERMINAL_RECEIPT"})
            continue
        try:
            body = path.read_bytes()
        except OSError as error:
            unavailable.append({"path": str(path), "error": str(error)})
            continue
        record = pin(path, body)
        refs = [binding for binding in announced
                if record["sha256"] == binding["sha256"] and binding["bytes"] in (None, record["bytes"])]
        if not refs:
            excluded.append({"path": str(path), "reason": "DOES_NOT_MATCH_TERMINAL_RECEIPT",
                             "observed_sha256": record["sha256"], "expected": announced})
            continue
        files.append(record)
        bindings[str(path)] = refs
        metadata[str(path)] = base64.b64encode(body).decode("ascii")

    db_binding = {}
    registered, canonical = DATABASES
    db1 = pin(registered, registered.read_bytes())
    accepted, = [ref for ref in declarations[registered] if ref["sha256"] == db1["sha256"]]
    db_binding[str(registered)] = accepted
    review = canonical.parent.parent / "verification.json"
    review_body = review.read_bytes()
    decision = json.loads(review_body)
    db2 = pin(canonical, canonical.read_bytes())
    assert decision["status"] == "PASS_MANAGED_RESEARCH_INTAKE_CANONICAL" and db2["sha256"] == decision["database_sha256"]
    db_binding[str(canonical)] = {"receipt": pin(review, review_body), "sha256": db2["sha256"]}
    metadata[str(review)] = base64.b64encode(review_body).decode("ascii")
    return ({"search_argv": command, "metadata": files, "terminal_manifest_pins": manifests,
             "metadata_terminal_bindings": bindings, "excluded_metadata": excluded,
             "unavailable_at_index": unavailable, "observed_metadata_path_count": len(paths),
             "databases": [db1, db2], "database_terminal_bindings": db_binding}, metadata)


def run(index, metadata):
    manifest_entries = {}
    for receipt in index["terminal_manifest_pins"]:
        path = receipt["path"]
        payload = base64.b64decode(metadata[path], validate=True)
        assert all(pin(Path(path), payload)[k] == receipt[k] for k in ("bytes", "sha256"))
        parsed = json.loads(payload)
        assert parsed["status"] == receipt["terminal_status"]
        manifest_entries[path] = {(str((ROOT / row["path"]).resolve()), row["sha256"])
                                  for field in ("deliverables", "artifacts") for row in parsed.get(field, ())
                                  if isinstance(row, dict) and row.get("path") and row.get("sha256")}
    for item in index["metadata"]:
        refs = index["metadata_terminal_bindings"][item["path"]]
        assert refs and all((item["path"], item["sha256"]) in manifest_entries[ref["receipt"]] for ref in refs)
    for item in index["databases"]:
        ref = index["database_terminal_bindings"][item["path"]]
        if isinstance(ref["receipt"], str):
            assert (item["path"], item["sha256"]) in manifest_entries[ref["receipt"]]
            continue
        body = base64.b64decode(metadata[ref["receipt"]["path"]], validate=True)
        assert pin(Path(ref["receipt"]["path"]), body) == ref["receipt"]
        verification = json.loads(body)
        assert verification["status"] == "PASS_MANAGED_RESEARCH_INTAKE_CANONICAL"
        assert verification["database_sha256"] == item["sha256"] == ref["sha256"]
    inputs = {}

    def get(path):
        body = path.read_bytes()
        inputs[str(path)] = pin(path, body)
        return json.loads(body)

    def upstream(wave, name):
        receipt = get(CROSS / wave / "RESULT.json")
        entry, = [r for r in receipt["deliverables"] if Path(r["path"]).name == name]
        inputs[entry["path"]] = entry
        return json.loads(pinned_body(entry))

    q = upstream("wave11", "impact_worklist.json")
    f = [row for row in upstream("wave11", "eligible_financial_unknown.json")
         if not row["nonpositive_exactly_observable_at_frozen_cell"]]
    assert (len(q), len(f)) == (685, 1324)
    qids, fids = ({item["native"] for item in work} for work in (q, f))
    assert not qids & fids and (len(qids), len(fids)) == (285, 828)
    prior = upstream("wave14", "financial_replay.json")
    pins = {Path(r["path"]).name: r for r in prior["frozen_inputs"]}
    for name in ("premath_snapshot.json", "security_master_native.csv", "strict_same_provider_201801.json"):
        inputs[pins[name]["path"]] = pins[name]
    nodes = {row["node"]["key"]: row["node"] for row in json.loads(
        pinned_body(pins["premath_snapshot.json"]))["node_order"]}
    master, cusips = master_index(pinned_body(pins["security_master_native.csv"]), qids | fids)
    target, = [row for row in json.loads(pinned_body(pins["strict_same_provider_201801.json"]))["rows"]
               if row["security_id"] == "SHARADAR:109765" and row["source_id"].endswith(":MeanRankRevGrowth")]
    assert target["value_status"] == "HELD" and target["raw_value"] is None
    assert target["actual_available_at"] is target["actual_published_at"] is None
    target = {key: target[key] for key in ("security_id", "period_id", "source_id", "value_status", "reason", "raw_value")}
    w9 = upstream("wave9", "intake_reverse_trace.json")
    provider_pins = {Path(row["path"]).name: row for row in w9["local_metadata_and_code_pins"]}
    snapshot = provider_pins["source_receipts_snapshot.json"]
    inputs[snapshot["path"]] = snapshot
    receipts = {source["table"]: source for source in json.loads(pinned_body(snapshot))["sources"]}
    registered = {}
    for table in SOURCE_TABLES:
        entry = provider_pins[table+".json"]
        inputs[entry["path"]] = entry
        actual = json.loads(pinned_body(entry))
        public = w9["provider"]["tables"][table]
        assert {key: actual[key] for key in public} == public
        assert all(actual[key] == receipts[table][key] for key in ("sha256","bytes","completed_at"))
        registered[table] = {**public, "receipt_file": entry,
                             "after_all_rank_cutoffs": clock(actual["completed_at"]) >
                             max(clock(nodes[row["node"]]["asof_at"]) for row in q + f)}
        assert registered[table]["after_all_rank_cutoffs"]
    matched, database, issues = intake_read(index, metadata, qids | fids, cusips)
    registrations = defaultdict(list)
    for item in database:
        for row in item["rows"]:
            registrations[row["kind"], row["id"]].append(
                {"path": item["database"]["path"], "body_sha256": row["body_sha256"]})
    receipt_groups = [{"kind": key[0], "id": key[1], "observations": attempts}
                      for key, attempts in sorted(registrations.items())]
    board = qualification_and_finance(q, f, master, nodes)
    counts = {}
    for name in ("QUALIFICATION", "FINANCIAL_ALREADY_ELIGIBLE"):
        records = [row for row in board if row["group"] == name]
        counts[name] = {"keys": len(records), "unique_natives": len({row["security_id"] for row in records}),
                        "firstadded_after_roster_date": sum(row["firstadded_is_after_roster_day"] is True for row in records),
                        "latest_master_updates_after_roster_date": sum(row["row_lastupdated_is_after_roster_day"] is True for row in records),
                        "missing_master_firstadded": sum(row["firstadded_is_after_roster_day"] is None for row in records),
                        "per_node": dict(Counter(row["node"] for row in records))}
    return {"status": "BOUNDED_RECEIPT_JOIN_STRICT_STILL_HELD", "input_files": list(inputs.values()),
            "identity_count": len(master), "master_cusip_lookup_count": len(cusips),
            "ambiguous_cusip_candidate_count": sum(len(v) > 1 for v in cusips.values()),
            "source_transport_receipts": registered, "authorized_json_files": len(index["metadata"]),
            "json_matched_files": matched, "json_unparsed_files": issues,
            "unavailable_at_index": index["unavailable_at_index"], "excluded_metadata_count": len(index["excluded_metadata"]),
            "native_registration_readback": database,
            "native_registrations_deduplicated_by_kind_and_id": receipt_groups,
            "pre_post": counts, "unique_key_records": board, "official_readback": target,
            "strict_status_changes": 0,
            "limits": "Native IDs or CUSIPs are lookup keys. The exact content/version, role and historical receipt must be joined before admission. "
                      "firstadded and lastupdated are provider date fields. The authenticated downloads identify saved vintages in 2026 only."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--live", action="store_true")
    opts = parser.parse_args()
    if opts.verify:
        scope = read(INDEX)
        archive = pinned_body(scope["captured_metadata"])
        metadata = json.loads(gzip.decompress(archive))
    else:
        scope, metadata = prepare_index()
        if opts.freeze:
            archive = gzip.compress(json.dumps(metadata).encode(), mtime=0)
            SNAPSHOT.write_bytes(archive)
            scope["captured_metadata"] = pin(SNAPSHOT, archive)
    report = run(scope, metadata)
    if opts.verify:
        assert read(OUTPUT) == report
    elif opts.freeze:
        write(INDEX, scope)
        write(OUTPUT, report)
    else:
        write(HERE / "receipt_live_scope.json", scope)
        write(HERE / "receipt_live_join.json", report)
    print(f"PASS 2009 unique keys, {report['identity_count']} native IDs, "
          f"{report['authorized_json_files']} JSON files, {len(report['json_matched_files'])} matches, "
          f"{len(report['json_unparsed_files'])} parse exceptions, "
          f"{sum(len(d['rows']) for d in report['native_registration_readback'])} verified DB rows")
