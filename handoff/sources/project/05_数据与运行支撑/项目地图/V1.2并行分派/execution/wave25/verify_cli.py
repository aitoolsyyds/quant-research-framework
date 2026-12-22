"""Exercise native 03 in separate processes and match 04's SQLite provenance."""
import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from replay import HERE, PROJECT, SOURCE_TREE, hash_body, ref, require, save


ACCEPTED = HERE / "accepted"
CORE = Path("03_风控与交易执行/V1.2自有模拟")
CLI = SOURCE_TREE / CORE / "historical_merger_cli.py"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canonical", action="store_true", help="Use the canonical CLI with this wave's isolated database.")
    args = parser.parse_args()
    output = HERE / ("native_cli_canonical" if args.canonical else "native_cli")
    output.mkdir(exist_ok=True)
    db = output / "ledger.sqlite3"
    env = dict(os.environ, PYTHONPATH=str(PROJECT / CORE))
    receipts = []

    def invoke(name, mode, src, destination, code, reason=None):
        argv = [sys.executable, "-B", str(CLI), mode, "--packet", str(src), "--db", str(destination)]
        result = subprocess.run(argv, cwd=HERE, env=env, capture_output=True, text=True, timeout=20)
        require(result.returncode == code and (reason is None or reason == result.stderr.strip()),
                f"NATIVE_RETURN_{name}: {result.returncode} {result.stderr}")
        receipts.append(dict(name=name, argv=argv, cwd=str(HERE), returncode=result.returncode,
                             stderr=result.stderr.strip(), packet_sha256=ref(src)["sha256"]))
        return json.loads(result.stdout) if code == 0 else None

    frozen = json.loads((ACCEPTED / "verification.json").read_bytes())
    for item in frozen["cases"]:
        ticker = item["ticker"]
        source = ACCEPTED / ticker / "03_packet.json"
        original = json.loads((ACCEPTED / ticker / "03_book.json").read_bytes())
        replay = invoke(ticker, "replay", source, db, 0)
        reread = invoke(ticker, "read", source, db, 0)
        require(replay == reread == original and reread["run_id"] == item["run_id"],
                "NATIVE_LEDGER_DIFFERS_FROM_04_SOURCE")
        before = ref(db)
        repeated = invoke(ticker + " duplicate", "replay", source, db, 0)
        require(repeated == original and ref(db) == before, "NATIVE_DUPLICATE_MUTATED_SQLITE")
    source = ACCEPTED / "EIGI/03_packet.json"
    original = json.loads(source.read_bytes())
    before = ref(db)
    for name, changes in (
        ("changed_subject", {"seat": {"security_id": "SHARADAR:195389"},
                             "evidence": {"security_id": "SHARADAR:195389"}}),
        ("changed_cash", {"evidence": {"usd_per_share": "9.51"}}),
        ("changed_entry_provenance", {"evidence": {"entry_evidence_sha256": "5" * 64}}),
        ("changed_licensed_source", {"evidence": {"authoritative_source_sha256": {
            **original["evidence"]["authoritative_source_sha256"], "prices_boundaries_native.parquet": "6" * 64}}}),
        ("unregistered_account_package", {"config": {"account_id": "isolated-unknown"}}),
        ("invented_credit", {"evidence": {"broker_cash_available_at": "2021-02-12T14:30:00+00:00"}}),
        ("late_public_clock", {"evidence": {"completion_evidence_available_by": original["seat"]["exit_at"]}}),
        ("changed_open_unit", {"evidence": {"event_shares_per_normalized_unit": "0.5"}}),
    ):
        candidate = deepcopy(original)
        for area, fields in changes.items():
            candidate[area].update(fields)
        for field in ("seat", "evidence"):
            candidate["config"][field + "_sha256"] = hash_body(candidate[field])
        path = output / f"{name}.json"
        save(path, candidate)
        denied = output / "must_not_exist.sqlite3"
        for mode, database in (("replay", denied), ("read", db)):
            invoke(name + " " + mode, mode, path, database, 2, "CASH_MERGER_PACKET_NOT_REGISTERED")
        require(not denied.exists() and ref(db) == before, "REJECTED_CLI_MUTATED_SQLITE")

    # Defensive integrity check using a disposable local copy of our own demonstration ledger.
    check_db = output / "changed_sqlite_copy.sqlite3"
    shutil.copyfile(db, check_db)
    with sqlite3.connect(check_db) as changed:
        run_id = hash_body(original)
        records = changed.execute("SELECT seq, snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq",
                                  (run_id,)).fetchall()
        previous = None
        for seq, encoded in records:
            event = json.loads(encoded)
            event.pop("ledger_id")
            event["previous_ledger_id"] = previous
            if event["kind"] == "cash_merger_receivable":
                event["merger_posting"]["gross_usd_per_share"] = "9.51"
            previous = hash_body(event)
            changed.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=?",
                            (json.dumps(dict(event, ledger_id=previous)), run_id, seq))
    invoke("changed SQLite chain with fresh digests", "read", source, check_db, 2,
           "CASH_MERGER_RESULTS_NOT_REGISTERED")
    require(ref(db) == before, "READ_CONTROL_MUTATED_ORIGINAL")
    save(output / "verification.json", dict(command_count=len(receipts), receipts=receipts,
                                              sqlite_ref=before, read_integrity_control=ref(check_db)))
    print(json.dumps(dict(native_commands=len(receipts), accepted=3 * len(frozen["cases"]),
                          rejected=len(receipts) - 3 * len(frozen["cases"]), shared_source_writes=0)))


if __name__ == "__main__":
    main()
