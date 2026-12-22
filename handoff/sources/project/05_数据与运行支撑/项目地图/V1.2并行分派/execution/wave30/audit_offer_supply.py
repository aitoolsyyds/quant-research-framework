"""Read the approved WMT/MSFT source and prove its native executable-input limits."""
import argparse
from contextlib import closing
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import selectors
import shutil
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
LANE = HERE.parent
BRANCHES = LANE.parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
DATA = PROJECT / "因子研究与量化选股/研究数据"
BUNDLE = DATA / "Sharadar全历史_2026-12-01"
IDENTITY = BRANCHES / "selection/wave26/public_readback.json"
CLOSE = PORTAL / "domains/data_support/close_batches.py"
AUTHORITY = CLOSE.with_name("close_batch_authority.json")
DB = PORTAL / "local/data_support/quote_batches.sqlite3"
PROOF = BRANCHES / "research/wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
OBSERVATION = PORTAL / "domains/historical_performance/close_observation.py"
JUDGE = BRANCHES / "research/real_handoff.py"
P1 = LANE / "continuous_paper.py"
GUARD = LANE / "p1_send_guard.py"
CATALOG = LANE / "p1_open_evidence.json"
P1_TARGET = LANE / "wave21/moderator_20261208_1435/approved_p1_target.json"
MARKET = LANE / "market_fixture.json"
OPTION = PORTAL / "domains/historical_performance/asset_research_spy_same_day.json"
MATRIX = DATA / "多源组合核查_2026-11-30/source_matrix.json"
CANDIDATES = DATA / "source_candidates.json"
ORIGINAL = "sharadar-20261208-052350-original"
DAYS = ("2026-12-04", "2026-12-07")
EXPECTED = {"MSFT": ("SHARADAR:198508", "594918104"), "WMT": ("SHARADAR:199233", "931142103")}


def require(test, detail):
    if not test:
        raise ValueError(detail)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def before(value):
    return stamp(datetime.fromisoformat(value) - timedelta(microseconds=1))


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


class Verification:
    def __init__(self, output):
        self.output = output
        self.calls = []

    def cli(self, label, args, cwd, code, reason=None):
        argv = [sys.executable, "-B", *map(str, args)]
        result = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=35)
        out = json.loads(result.stdout) if result.stdout.strip() else None
        self.calls.append({
            "name": label, "argv": argv, "cwd": str(cwd), "exit_code": result.returncode,
            "native_rejection": reason, "stdout_sha256": sha256(result.stdout.encode()).hexdigest(),
            "stderr_last_line": result.stderr.strip().splitlines()[-1] if result.stderr.strip() else None,
        })
        require(result.returncode == code, (label, result.returncode, result.stderr))
        if reason:
            require((out and out.get("reason") == reason) or
                    (result.stderr.strip().splitlines() or [""])[-1].endswith(reason),
                    (label, reason, result.stderr, out))
        return out

    def query_portal(self, at, received):
        argv = [sys.executable, "-B", str(PORTAL / "serve.py"), "--port", "0",
                "--state-dir", str(self.output / "portal_state")]
        server = subprocess.Popen(argv, cwd=PORTAL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        results = []
        try:
            with selectors.DefaultSelector() as select:
                select.register(server.stdout, selectors.EVENT_READ)
                require(select.select(10), "LOCAL_PORTAL_NOT_READY")
                address = server.stdout.readline().strip().split(" ")[-1].split("/apps/web/")[0]
            require(address.startswith("http://127.0.0.1:"), "PORTAL_ADDRESS_NOT_LOOPBACK")
            opener = build_opener(ProxyHandler({}))
            for day, time, expected, reason in (
                (DAYS[-1], before(received), 404, "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE"),
                (DAYS[-1], received, 200, None),
                (DAYS[-1], at, 200, None),
                ("2026-12-08", at, 404, "CURRENT_CLOSE_OBSERVATION_NOT_FOUND"),
            ):
                path = "/api/research-close-observation?" + urlencode({"date": day, "reported_at": time})
                try:
                    with opener.open(address + path, timeout=5) as response:
                        code, result = response.status, json.load(response)
                except HTTPError as error:
                    with error:
                        code, result = error.code, json.load(error)
                require(code == expected and result.get("error") == reason, (path, code, result))
                if code == 200:
                    q = result["quotes"]
                    require(q["received_at"] == received and q["session_row_count"] == 2 and
                            q["row_count"] == 4 and set(q) == {"status", "received_at", "row_count",
                            "session_row_count", "session_count", "provider_publication_known"},
                            "PORTAL_EOD_SCOPE_NOT_CONFIRMED")
                results.append({"method": "GET", "path": path, "status": code, "response": result})
        finally:
            server.terminate()
            _, stderr = server.communicate(timeout=8)
        return {"argv": argv, "terminated_exit_code": server.returncode, "http": results,
                "server_request_log": stderr.splitlines()}


def provider_archive():
    entries = read(BUNDLE / "download_manifest.json")["tables"]
    archives = sorted(path.name for path in (BUNDLE / "raw").glob("*.zip"))
    require(len(entries) == len(archives) == 14, ("BUNDLE_RAW_INVENTORY_CHANGED", archives))
    schemas = {}
    for name in ("stocks", "funds", "daily", "tickers"):
        parquet = pq.ParquetFile(BUNDLE / "clean" / (name + ".parquet"))
        cols = parquet.schema_arrow.names
        with ZipFile(BUNDLE / "raw" / (name + ".zip")) as archive:
            members = [n for n in archive.namelist() if n.lower().endswith(".csv")]
            require(len(members) == 1, ("UNEXPECTED_ZIP_LAYOUT", name))
            member = archive.getinfo(members[0])
            with archive.open(member) as raw:
                header = next(csv.reader([raw.readline().decode("utf-8-sig")]))
        require(header == cols, ("RAW_AND_CLEAN_FIELDS_MISMATCH", name))
        schemas[name] = {"fields": cols, "original_member_crc32_from_zip_header": f"{member.CRC:08x}",
                         "parquet_rows_from_footer": parquet.metadata.num_rows}
    return {"raw_zip_inventory": archives, "known_take_scope": "Sharadar Full History Bundle",
            "native_fields": schemas, "method": "inventory, four raw headers, Parquet footers; no bulk price read"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_name")
    args = parser.parse_args()
    require(Path(args.run_name).name == args.run_name and args.run_name not in {"", ".", ".."},
            "RUN_NAME_MUST_BE_LOCAL_DIRECTORY")
    output = HERE / args.run_name
    output.mkdir(mode=0o700)
    test = Verification(output)
    at = stamp(datetime.now(timezone.utc))
    close_cli = ["-m", "domains.data_support.close_batches"]
    old = read(PROOF)
    original_sha = pin(DB)
    market_data = read(AUTHORITY)
    declared = market_data["batches"][ORIGINAL]
    identity = read(IDENTITY)
    require(old["sqlite_sha256"] == original_sha and set(market_data["batches"]) == {ORIGINAL},
            "LIVE_05_INVENTORY_DRIFT")
    copied = output / DB.name
    shutil.copyfile(DB, copied)
    copied.chmod(0o600)
    captured = PROJECT / declared["receipt"]["path"]
    payload = PROJECT / declared["payload"]["path"]
    file_refs = (IDENTITY, DB, PROOF, AUTHORITY, CLOSE, captured, payload, BUNDLE / "DATA_HANDOFF.md",
                 BUNDLE / "download_manifest.json", BUNDLE / "clean/tickers.parquet", MATRIX, CANDIDATES,
                 OPTION, PORTAL / "serve.py", OBSERVATION, JUDGE, P1, CATALOG, GUARD, P1_TARGET, MARKET)
    input_pins = {path: pin(path) for path in file_refs}
    require(input_pins[DB] == original_sha, "CANONICAL_DB_CHANGED_BEFORE_AUDIT")
    receipt = read(captured)
    first = stamp(datetime.fromisoformat(receipt["response_received_at"]))
    listed = old["durable_registered_at"]
    test.cli("05 before actual receipt", [*close_cli, "inspect", "--batch-id", ORIGINAL, "--as-of", before(first)],
             PORTAL, 2, "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    proof = test.cli("05 at actual receipt", [*close_cli, "inspect", "--batch-id", ORIGINAL, "--as-of", first],
                     PORTAL, 0)
    verified_rows = {(r["symbol"], r["session_date"], r["security_id"]) for r in proof["rows"]}
    require(verified_rows == {(ticker, day, ids[0]) for ticker, ids in EXPECTED.items() for day in DAYS} and
            proof["calendar_market"] == "XNYS_core" and proof["vendor_first_published_at"] is None and
            proof["valuation_basis"] == "split_normalized_daily_close" and proof["source_received_at"] == first and
            pin(payload) == proof["response_sha256"] and pin(captured) == proof["source_receipt_sha256"],
            "BOUND_RECEIPT_OR_SECURITY_DIFFERS")
    for ticker, ids in EXPECTED.items():
        require((identity[ticker]["security_id"], identity[ticker]["cusip"]) == ids and
                market_data["allowed_instruments"][ticker] == ids[0], ("INCORRECT_PERMANENT_ID", ticker))
    with payload.open(newline="", encoding="utf-8") as handle:
        fields = next(csv.reader(handle))
    require(fields == ["ticker", "date", "close", "closeunadj", "volume", "lastupdated"], "PROVIDER_FIELDS_CHANGED")
    session_base = [*close_cli, "read-session", "--state", output, "--session"]
    test.cli("05 before actual registration", [*session_base, DAYS[-1], "--as-of", before(listed)],
             PORTAL, 2, "CLOSE_BATCH_NOT_VISIBLE")
    bound = test.cli("05 batch recovered at first durable timestamp",
                     [*close_cli, "read-batch", "--state", output, "--batch-id", ORIGINAL, "--as-of", listed],
                     PORTAL, 0)
    require(bound["registered_at"] == listed and bound["proof"] == proof and len(bound["revisions"]) == 4,
            "05_DURABLE_READBACK_DIFFERS")
    for date in DAYS:
        view = test.cli("05 latest dated marks " + date, [*session_base, date, "--as-of", at], PORTAL, 0)
        require(view["marks_only"] is True and {r["security_id"] for r in view["revisions"]} ==
                {ids[0] for ids in EXPECTED.values()} and view["authorized_03_run_id"] is None,
                "05_DATE_READBACK_DIFFERS")
        write(output / ("05_" + date + "_marks.json"), view)
    test.cli("05 no Dec 8 registered marks", [*session_base, "2026-12-08", "--as-of", at],
             PORTAL, 2, "CLOSE_BATCH_NOT_VISIBLE")
    test.cli("05 no admitted execution-offer batch", [*close_cli, "inspect", "--as-of", at,
             "--batch-id", "wmt-msft-execution-offer-unregistered-probe"], PORTAL, 2, "CLOSE_BATCH_UNKNOWN")
    require(pin(DB) == pin(copied) == original_sha, "CLOSE_DATABASE_CHANGED_BY_AUDIT")

    marks = output / ("05_" + DAYS[-1] + "_marks.json")
    test.cli("01 rejection of exact 05 EOD session as a decision snapshot",
             [JUDGE, "judge", marks, "--expected-sha256", pin(marks), "--path", "short_term"],
             PROJECT, 1, "SNAPSHOT_SHA256_MISMATCH")
    controlled = output / "03_control_no_order.sqlite3"
    target = read(P1_TARGET)
    submit = ["submit", "--target", P1_TARGET, "--market"]
    market_args = ["--context", "day1"]
    test.cli("03 exact EOD session refused in guarded P1 market input",
             [P1, "--db", controlled, *submit, marks, "--market-sha256", pin(marks), *market_args],
             PROJECT, 2, "P1_PROFILE_TARGET_NOT_APPROVED")
    require(not controlled.exists(), "P1_REFUSAL_CREATED_LEDGER")
    pending = test.cli("03 isolated sealed regression setup for quote ID gate",
                       [P1, "--db", controlled, *submit, MARKET, "--market-sha256", pin(MARKET), *market_args],
                       PROJECT, 0)
    require(pending["status"] == "PENDING" and pending["scope"] == "synthetic_only", "P1_NOT_SYNTHETIC_PENDING")
    isolated_sha = pin(controlled)
    for evidence_id in (ORIGINAL, *[f"{ids[0]}/{DAYS[-1]}" for ids in EXPECTED.values()]):
        test.cli("03 EOD evidence identity refused " + evidence_id, [P1, "--db", controlled,
                 "record-opening-evidence", "--target-id", target["target_id"], "--evidence-id", evidence_id],
                 PROJECT, 2, "P1_OPENING_EVIDENCE_UNKNOWN")
    still = test.cli("03 isolated synthetic lookup after all refusals",
                     [P1, "--db", controlled, "lookup", "--target-id", target["target_id"]], PROJECT, 0)
    with closing(sqlite3.connect(controlled.as_uri() + "?mode=ro", uri=True)) as db:
        record_count = db.execute("SELECT COUNT(*) FROM opening_evidence").fetchone()[0]
    require(still == pending and pin(controlled) == isolated_sha and record_count == 0
            and pending["filled_quantity"] == "0.000000", "03_REFUSAL_MODIFIED_SIMULATOR")

    portal = test.query_portal(at, first)
    require(pin(DB) == original_sha, "CANONICAL_DB_CHANGED_AFTER_HTTP")
    stock_archive = provider_archive()
    source_catalog = {row["source"]: row["status"] for row in read(MATRIX)["rows"]}
    for path, starting_pin in input_pins.items():
        require(pin(path) == starting_pin, ("SOURCE_DRIFT_DURING_AUDIT", path))
    verified = {
        "status": "PASS_LOCAL_AUDIT_AWAITING_AUTHORIZED_EXECUTABLE_OFFER",
        "audit_at_utc": at,
        "audit_new_york": datetime.fromisoformat(at).astimezone(ZoneInfo("America/New_York")).isoformat(),
        "stock_ids": {ticker: {"security_id": ids[0], "cusip": ids[1]} for ticker, ids in EXPECTED.items()},
        "05_inventory": {"provider": proof["provider"], "source_id": proof["source_id"], "batches": [ORIGINAL],
                         "storage_scope": bound["storage_profile"], "calendar": proof["calendar_market"],
                         "basis": proof["valuation_basis"], "raw_fields": fields, "rows": proof["rows"],
                         "first_local_source_receipt": first, "first_durable_05_registration": listed,
                         "provider_first_publication": None, "execution_order_book_rows": 0},
        "bulk_bundle": stock_archive,
        "market_source_candidate_registry": source_catalog,
        "prior_candidate_list": [r["source"] for r in read(CANDIDATES)["sources"]],
        "sealed_p1_catalog_scope": read(CATALOG)["scope"],
        "other_license_portal_quote_record": {
            "asset": "OSI:SPY   230915C00440000", "product": "Cboe historic equity-option example",
            "session_date": "2023-08-25", "matches_requested_stock": False},
        "portal_isolated_loopback": portal,
        "03_artifacts": {"approved_current_stock_targets": 0, "p1_synthetic_setup_only": True,
                         "p1_synthetic_open_evidence_rows": record_count, "p1_synthetic_filled_quantity": "0.000000",
                         "p1_isolated_rejection_db_sha256": isolated_sha},
        "runs": test.calls, "input_sha256": {str(path.relative_to(PROJECT)): value
                                              for path, value in input_pins.items()},
        "inputs_stable_through_run": True,
        "read_only_source_registry_unchanged": True, "new_external_market_requests": 0, "orders": 0,
    }
    write(output / "VERIFICATION.json", verified)
    print(f"PASS {len(test.calls)} native commands, {len(portal['http'])} isolated loopback GETs, "
          "4 authorised closing marks and no admitted executable-offer row.")


if __name__ == "__main__":
    main()
