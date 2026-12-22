"""Apply the existing 03/04 engines to the preselected historical overlap window."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
sys.path[:0] = [str(HERE.parent / "wave4"), str(MAP / "V1.2中控联调")]
from historical_netting import combine, document, for_04, hash_body, require, write
from historical_portfolio import events_for, load_book, persist
from historical_03_to_04 import report_inputs
from performance import build_report

ACCOUNT = "v12-research-verified-overlap-wave5"
SCHEMA = """CREATE TABLE IF NOT EXISTS replay (
    run_id TEXT PRIMARY KEY, source_runs TEXT NOT NULL,
    payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL
)"""


def read(path):
    return json.loads(path.read_bytes())


def payload(coverage, output, as_of):
    result = read(coverage / "coverage.json")
    choice = result["chosen"]
    require(choice is not None and choice["state"] == "COMPLETE", "NO_COMPLETE_HISTORICAL_OVERLAP")
    books, reports, native_inputs, native_unchanged = {}, {}, {}, []
    for name in result["scan_scope"]["factors"]:
        packet_file = coverage / (name + "_packet.json")
        packet = read(packet_file)
        chosen_months = [period["target"]["target"]["period_id"] for period in packet["periods"]]
        require(chosen_months == choice["score_months"] and packet["periods"][0]["open_at"] == choice["from"]
                and packet["periods"][-1]["close_at"] == choice["to"], "PACKET_WINDOW_DIFFERS_FROM_SCAN")
        db = output / f"{name}.sqlite3"
        before = sha256(db.read_bytes()).hexdigest() if db.exists() else None
        persisted = persist(db, packet)
        expected_id = hash_body(packet)
        books[name] = load_book(db, expected_id)
        require(persisted == books[name] and books[name]["events"] == events_for(packet), "NATIVE_REPLAY_MISMATCH")
        if before:
            require(sha256(db.read_bytes()).hexdigest() == before, "NATIVE_REPLAY_MODIFIED_EXISTING_DATABASE")
            native_unchanged.append(name)
        native_inputs[name] = report_inputs(books[name], as_of)
        reports[name] = build_report(native_inputs[name])
    combined = combine(books, ACCOUNT)
    for event in combined["events"]:
        observed = [{"security_id": row["security_id"], "direction": row["direction"]}
                    for row in choice["matches"] if (row["kind"], row["at"]) == (event["kind"], event["as_of"])]
        actual = [{key: row[key] for key in ("security_id", "direction")} for row in event["overlaps"]]
        require(actual == observed, "CANDIDATE_DIRECTIONS_DIFFER_FROM_NATIVE_LEDGER")
    combined_input = for_04(combined, as_of)
    return {
        "availability_at": as_of, "native_books": books, "native_04_inputs": native_inputs, "native_04_reports": reports,
        "book": combined, "ledger_04": combined_input, "report_04": build_report(combined_input),
    }, native_unchanged


def run(coverage, output):
    output.mkdir(exist_ok=True)
    db_path = output / "combined.sqlite3"
    run_binding = {path.name: sha256(path.read_bytes()).hexdigest()
                   for path in sorted(coverage.glob("*.json"))}
    run_id = hash_body({"version": "05-overlap-1", "source_files": run_binding, "account": ACCOUNT})
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("SELECT payload, payload_sha256 FROM replay WHERE run_id=?", (run_id,)).fetchone()
        require(existing is not None or db.execute("SELECT COUNT(*) FROM replay").fetchone()[0] == 0,
                "OUTPUT_HAS_DIFFERENT_RUN")
        if existing:
            stored, checksum = existing
            as_of = json.loads(stored)["availability_at"]
        else:
            as_of = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        value, unchanged = payload(coverage, output, as_of)
        text, observed = document(value)
        source_runs = {name: book["run_id"] for name, book in value["native_books"].items()}
        if existing:
            require((text, observed) == (stored, checksum), "REPLAY_PAYLOAD_MISMATCH")
        else:
            db.execute("INSERT INTO replay VALUES (?,?,?,?)", (run_id, document(source_runs)[0], text, observed))
    with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "COMBINED_SQLITE_CHECK_FAILED")
        receipt = db.execute("SELECT run_id,payload_sha256 FROM replay").fetchall()
        require(receipt == [(run_id, observed)], "COMBINED_REOPEN_OR_DUPLICATE_MISMATCH")
    for key, artifact in (("book", "combined_book.json"), ("ledger_04", "combined_04_input.json"),
                          ("report_04", "combined_04_report.json"), ("native_04_reports", "native_04_reports.json")):
        path = output / artifact
        if path.exists():
            require(read(path) == value[key], "EXISTING_EXPORT_CONTENT_CONFLICT")
        else:
            write(path, value[key])
    return {
        "status": "REPLAYED" if existing else "NEW", "run_id": run_id, "availability_at": as_of,
        "payload_sha256": observed, "source_runs": source_runs,
        "sqlite_sha256": {path.name: sha256(path.read_bytes()).hexdigest() for path in sorted(output.glob("*.sqlite3"))},
        "reopened_native_unchanged": unchanged, "four_account_fields_reconciled": True,
        "closing_nav": value["report_04"]["closing_nav"], "total_fees": value["report_04"]["fees"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coverage", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    require(out.is_relative_to(HERE) and out != HERE, "OUTPUT_MUST_BE_IN_WAVE5")
    print(json.dumps(run(args.coverage, out)))
