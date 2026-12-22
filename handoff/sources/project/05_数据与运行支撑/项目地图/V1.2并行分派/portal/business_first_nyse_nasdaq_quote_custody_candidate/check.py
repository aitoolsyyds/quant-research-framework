"""Verify the closest NYSE receipt and census the project-native signed opening archives."""
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from hashlib import file_digest
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
CAPTURE = LANES / "research/wave10/captured"
JPM = CAPTURE / "jpm_daily.json"
MANIFEST = CAPTURE / "manifest.json"
MASTER = PROJECT / "因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
SOURCE_POLICY = LANES / "research/current_common_stock_policy.json"
JPM_ID = "SHARADAR:199853"
DATE = "2026-12-07"
CONTROLS = {
    "managed_open_01_evidence_candidate": "input",
    "managed_open_market_publisher_candidate": "private",
    "managed_open_sources_increment_integration": "intake",
}
sys.path.insert(0, str(PORTAL))

from domains.data_support import close_batches, managed_open_market
from domains.opportunities import store
from domains.user_config import managed_close, managed_open_sources, replay


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def pin(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def bound(ref):
    path = PROJECT / ref["path"]
    check(path.resolve().is_relative_to(PROJECT) and digest(path) == ref["sha256"], ref)
    return read(path)


def utc(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


def jpm_snapshot():
    manifest = read(MANIFEST)
    receipt = manifest["files"][JPM.name]
    check(receipt["status"] == 200 and receipt["bytes"] == JPM.stat().st_size
          and receipt["sha256"] == digest(JPM), "JPM saved response no longer matches")
    chart, = read(JPM)["chart"]["result"]
    meta = chart["meta"]
    start, end = (meta["currentTradingPeriod"]["regular"][key] for key in ("start", "end"))
    observed = utc(meta["regularMarketTime"])
    captured = manifest["captured_at"]
    response = parsedate_to_datetime(receipt["response_date"])
    with MASTER.open(newline="") as handle:
        identity, = [row for row in csv.DictReader(handle) if row["ticker"] == "JPM" and row["table"] == "stocks"]
    check(meta["currency"] == "USD" and meta["symbol"] == identity["ticker"] and meta["fullExchangeName"] == identity["exchange"]
          and identity["security_id"] == JPM_ID and identity["category"] == "Domestic Common Stock Primary Class"
          and datetime.fromisoformat(utc(start)) <= datetime.fromisoformat(observed) <
          datetime.fromisoformat(captured) < datetime.fromisoformat(utc(end))
          and datetime.fromisoformat(manifest["started_at"]) <= response <= datetime.fromisoformat(captured)
          and utc(chart["timestamp"][0])[:10] == "2024-10-15" and observed[:10] == DATE,
          "Date or permanent-identity interpretation changed")
    need_fields = ("bid", "ask", "bidSize", "askSize")
    check(not set(need_fields).intersection(meta), "Reevaluate source now containing quote fields")
    return {"security_id": JPM_ID, "listed_mic": "XNYS", "ticker": "JPM",
            "symbol_map": {k: identity[k] for k in ("current_company_cik_candidate", "figi", "category", "lastupdated")},
            "historical_chart_day": utc(chart["timestamp"][0])[:10], "metadata_regular_session_day": DATE,
            "vendor_last_price_label_at": observed, "http_response_date": response.isoformat(),
            "bounded_project_archive_capture_at": captured,
            "vendor_regular_market_price": str(meta["regularMarketPrice"]),
            "vendor_session_volume_field": meta["regularMarketVolume"],
            "archive_response": pin(JPM), "capture_manifest": pin(MANIFEST),
            "raw_execution_venue": None, "firm_bid": None, "firm_ask": None, "firm_ask_shares": None,
            "original_message_or_quote_condition": None, "execution_use_license": None,
            "reported_bbo_available_at": None, "regular_market_field_scope": "public research response metadata"}


def signed_inventory(calendar):
    inventory = []
    for name, config in CONTROLS.items():
        root = HERE.parent / name
        for path in sorted(root.glob("*/**/independently-signed-source-receipt.json")):
            receipt = read(path)
            payload = receipt["payload"]
            folder = root / path.relative_to(root).parts[0] / config
            license_path = folder / "opening-licensing.json"
            license_doc = read(license_path)
            feed = bound(license_doc["raw_open_feed"])
            check(license_doc["scope"] == feed["scope"] == payload["scope"] == managed_open_sources.CONTROL,
                  (path, "Reassess discovered non-control data"))
            role = managed_open_market.SOURCE_ROLE
            issuer = {"producer_id": feed["ingestor_id"], "public_key": feed["ingestor_public_key"]}
            try:
                signed = managed_open_sources.signed_payload(receipt, role, {"publishers": {role: issuer}})
            except replay.Rejected as error:
                signature = error.code
            else:
                check(signed == payload, path)
                signature = "signature_valid"
            raw_ref = payload["raw_packet"]
            raw = PROJECT / raw_ref["path"]
            raw_sha = digest(raw)
            packet = read(raw)
            modes = sorted({row["listing_mic"] for row in packet["rows"]})
            checked = None
            if path.parent.name == "approved":
                start, _ = managed_open_sources.session_times(calendar, payload["session_date"])
                check(signature == "signature_valid" and raw_sha == raw_ref["sha256"]
                      and packet["scope"] == payload["scope"] and packet["run_id"] == payload["run_id"]
                      and packet["target_id"] == payload["target_id"], (path, "Approved synthetic source changed"))
                quantities, _ = managed_open_market.opening_quotes(packet, payload, feed, set(feed["instruments"]), start)
                checked = {"validated_fixture_security_count": len(quantities)}
            inventory.append({"family": name, "subcase": path.parent.name, "receipt": pin(path),
                              "run": payload["run_id"], "target": payload["target_id"],
                              "scope": payload["scope"], "session": payload["session_date"],
                              "recorded_control_receipt_at": payload["received_at"], "signature": signature,
                              "raw_packet_path": raw_ref["path"], "raw_packet_hash_matches": raw_sha == raw_ref["sha256"],
                              "listing_mics": modes, "native_opening_check": checked})
    return inventory


def invoke(module, args, reason):
    child = subprocess.run([sys.executable, "-B", "-m", module, *map(str, args)], cwd=PORTAL,
                           text=True, capture_output=True, timeout=35)
    check(child.returncode == 2 and not child.stderr, (child.returncode, child.stdout, child.stderr))
    body = json.loads(child.stdout)
    check(body["reason"] == reason, body)
    return {"module": module, "exit": child.returncode, "body": body}


def effective_inputs(jpm, approved):
    with TemporaryDirectory(prefix="narrow-current-", dir=HERE) as temp:
        private = Path(temp)
        source_quotes = LOCAL / "data_support/quote_batches.sqlite3"
        source_cards = LOCAL / "opportunities.sqlite3"
        for path in (source_quotes, source_cards):
            check(not any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-journal")), path)
        quotes = Path(shutil.copyfile(source_quotes, private / source_quotes.name))
        cards = Path(shutil.copyfile(source_cards, private / source_cards.name))
        orig = digest(quotes), digest(cards)
        absent = []
        for cut in (jpm["vendor_last_price_label_at"], jpm["bounded_project_archive_capture_at"]):
            try:
                close_batches.read(private, cut, False, day=DATE)
            except ValueError as error:
                check(str(error) == "CLOSE_BATCH_NOT_VISIBLE", str(error))
                absent.append({"cutoff": cut, "reason": str(error)})
            else:
                raise RuntimeError("Unexpected current close coverage at intraday clock")
        with closing(sqlite3.connect(quotes.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            rows = [json.loads(body) for body, in db.execute(
                "SELECT body FROM portal_records WHERE kind=? ORDER BY id", (close_batches.KIND,))]
        capture, = [row for row in rows if any(rev["session_date"] == DATE for rev in row["revisions"])]
        close = close_batches.read(private, capture["registered_at"], False, day=DATE)
        check(close["marks_only"] is True and all(r["security_id"] != JPM_ID for r in close["revisions"]),
              "JPM originally registered among licensed marks")
        with closing(store.connect(cards, "ro")) as con:
            kinds = dict(con.execute("SELECT scope,count(*) FROM opportunity_version GROUP BY scope"))
            count = con.execute("SELECT count(*) FROM opportunity_version WHERE json_extract(body,'$.symbol')='JPM'"
                                " OR instr(body,?)>0", (JPM_ID,)).fetchone()[0]
        cards_now = store.read_opportunities(cards, scope="current")["items"]
        actual_cards = [{"key": row["key"], "permanent_id": row["card"]["permanent_security_id"],
                         "status": row["card"]["decision"], "actual_formal_receipt": row["card"]["formal_decision_received_at"],
                         "execution_eligible": row["card"]["execution_eligible"]} for row in cards_now]
        check(count == 0 and not any(row["execution_eligible"] for row in actual_cards) and
              (digest(quotes), digest(cards)) == orig, "A quote or current card was added")
    one = next(row for row in approved if row["family"] == "managed_open_01_evidence_candidate")
    lookups = [invoke(module, ("probe", "--run", one["run"]), "OPEN_INPUT_NO_APPROVED_CURRENT_RUN") for module in (
        "domains.data_support.managed_open_market", "domains.user_config.managed_open_target")]
    return {"05_jpm_capture_cutoff_checks": absent, "05_current_marks_first_visible_for_session": close,
            "01_current_cards": actual_cards, "01_storage_scope_counts": kinds, "01_exact_JPM_records": count,
            "05_and_02_attempt_to_read_actual_fixture_identity_under_current_authority": lookups,
            "tested_isolated_identity": {key: one[key] for key in ("run", "target", "receipt")},
            "confirmed_immutable_copies": True}


def main():
    files = [JPM, MANIFEST, MASTER, SOURCE_POLICY, close_batches.AUTHORITY, managed_close.REGISTRY,
             LOCAL / "data_support/quote_batches.sqlite3", LOCAL / "opportunities.sqlite3"]
    pins = [pin(path) for path in files]
    registry = managed_close.registry()
    check(not registry["runs"], "New canonical runs require review")
    jpm = jpm_snapshot()
    inventory = signed_inventory(registry["calendar"])
    accepted = [row for row in inventory if row["native_opening_check"] is not None]
    checks = effective_inputs(jpm, accepted)
    check(pins == [pin(path) for path in files], "Original sources changed")
    native_scope = read(SOURCE_POLICY)
    output = {"status": "HELD_NATIVE_OPEN_NO_CURRENT_AUTHORITY_NYSE_INDICATIVE_SNAPSHOT_ONLY",
              "pins": pins, "actual_NYSE_JPM_receipt": jpm,
              "native_authority": {"current_runs": len(registry["runs"]),
                                   "05_close_asset_ids": close_batches.authority()["allowed_instruments"],
                                   "01_current_policy_venue": native_scope["listing_mic"],
                                   "01_current_policy_approval": native_scope["approval"]},
              "signed_source_inventory": {"rows": len(inventory), "scopes": dict(Counter(r["scope"] for r in inventory)),
                  "signature_status": dict(Counter(r["signature"] for r in inventory)),
                  "bound_raw_packets": sum(row["raw_packet_hash_matches"] for row in inventory),
                  "natively_replayed_positive_fixtures": len(accepted),
                  "positive_fixture_mics": sorted({m for row in accepted for m in row["listing_mics"]}),
                  "native_data": inventory}, "original_readbacks": checks, "new_formal_receipts": 0}
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
