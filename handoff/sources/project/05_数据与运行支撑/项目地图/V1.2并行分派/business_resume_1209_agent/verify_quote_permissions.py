"""Read actual valuation permissions and exercise the native opening guards offline."""

from copy import deepcopy
import csv
from datetime import datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parent
ENGINE = HERE.parents[2] / "Investment_OS_2.0"
STATE = ENGINE / "local"
PORTAL = LANES / "portal"
CONTROL = PORTAL / "managed_open_market_publisher_candidate/acceptance-owf60mnv/private"
JPM_READBACK = PORTAL / "business_first_nyse_nasdaq_quote_custody_candidate/MODERATOR_READBACK.json"
REVIEW_POLICY = LANES / "research/current_common_stock_policy.json"

sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches, managed_open_market
from domains.user_config import managed_close, managed_open_sources, replay


def load(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "sha256": file_digest(stream, "sha256").hexdigest()}


def cli(module, args, expected):
    command = [sys.executable, "-B", "-m", module, *args]
    output = subprocess.run(command, cwd=ENGINE, capture_output=True, text=True, check=False)
    assert output.returncode == expected and not output.stderr, output
    return {"argv": command, "exit": output.returncode, "body": json.loads(output.stdout)}


def rejected(operation, expected):
    try:
        operation()
    except ValueError as error:
        assert str(error) == expected, str(error)
        return expected
    raise AssertionError(f"Expected {expected}")


def guard_checks(batch_id, spec, authority, now):
    feed = load(CONTROL / "raw-open-feed-authority.json")
    packet = load(CONTROL / "approved/source-original-events.json")
    proof = load(CONTROL / "approved/independently-signed-source-receipt.json")["payload"]
    assert feed["scope"] == packet["scope"] == proof["scope"] == managed_open_sources.CONTROL
    session, run, target = packet["session_date"], packet["run_id"], packet["target_id"]
    open_at = packet["rows"][0]["observed_at"]
    registry = managed_close.registry()
    assert not registry["runs"]
    opening = cli("domains.data_support.managed_open_market", ["probe", "--run", run], 2)
    assert opening["body"]["reason"] == "OPEN_INPUT_NO_APPROVED_CURRENT_RUN"
    scope = {"scope": managed_open_sources.CURRENT}
    close_only = rejected(lambda: managed_open_market.feed_authority(authority, scope),
                          "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    receipt = replay.PROJECT / spec["receipt"]["path"]
    assert pin(receipt)["sha256"] == spec["receipt"]["sha256"]
    substituted = rejected(lambda: managed_open_market.licensed_source(
        spec["receipt"], feed, scope, run, session, target, open_at, now),
        "OPEN_INPUT_INVALID_SIGNED_ENVELOPE")
    security = packet["rows"][0]["security_id"]
    securities = {security}
    xnas = managed_open_market.opening_quotes(packet, proof, feed, securities, open_at)
    nyse_packet, nyse_feed = deepcopy(packet), deepcopy(feed)
    nyse_packet["rows"][0].update(listing_mic="XNYS", venue_mic="XNYS")
    nyse_feed["instruments"][security]["listing_mic"] = "XNYS"
    xnys = managed_open_market.opening_quotes(nyse_packet, proof, nyse_feed, securities, open_at)
    assert xnys == xnas and set(xnas[0]) == securities
    nyse_packet["rows"][0]["venue_mic"] = "XNAS"
    mismatch = rejected(lambda: managed_open_market.opening_quotes(nyse_packet, proof, nyse_feed, securities, open_at),
                        "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID")
    return {"valuation_batch": batch_id, "native_open_probe": opening,
            "valuation_authority_as_open_feed_refusal": close_only, "actual_valuation_receipt_as_open_refusal": substituted,
            "fixture": {"qualification_scope": "in_memory_parser_test_only", "archived_fixture_venue": "XNAS",
                        "private_xnas_original_parsed": True, "private_xnys_consistent_fields_parsed": True,
                        "private_xnys_xnas_venue_mismatch": mismatch, "granted_permissions": 0}}


def main():
    now = datetime.now(timezone.utc).isoformat()
    protected = [close_batches.AUTHORITY, close_batches.LICENSE, managed_close.REGISTRY, REVIEW_POLICY,
                 STATE / "data_support/quote_batches.sqlite3", STATE / "policies.sqlite3"]
    before = [pin(path) for path in protected]
    authority = close_batches.authority()
    actual = {batch: spec for batch, spec in authority["batches"].items() if spec["scope"] == close_batches.ACTUAL}
    newest, spec = max(actual.items(), key=lambda item: max(item[1]["dates"]))
    valuation = cli("domains.data_support.close_batches", ["inspect", "--batch-id", newest, "--as-of", now], 0)
    assert valuation["body"]["valuation_basis"] == "split_normalized_daily_close"
    assert len(valuation["body"]["rows"]) == 2
    receipt = close_batches.read(STATE / "data_support", now, False, batch=newest)
    assert receipt["proof"] == valuation["body"] and receipt["storage_profile"] == "licensed_local_observation"
    raw, receipt_path = [replay.PROJECT / spec[key]["path"] for key in ("payload", "receipt")]
    with raw.open(newline="") as stream:
        fields = csv.DictReader(stream).fieldnames
    assert fields == close_batches.FIELDS
    raw_meta = load(receipt_path)
    assert raw_meta["provider_first_published_at"] is None

    jpm = load(JPM_READBACK)["actual_NYSE_JPM_receipt"]
    jpm_path = replay.PROJECT / jpm["archive_response"]["path"]
    assert pin(jpm_path)["sha256"] == jpm["archive_response"]["sha256"]
    metadata = load(jpm_path)["chart"]["result"][0]["meta"]
    assert jpm["listed_mic"] == "XNYS" and "regularMarketVolume" in metadata
    assert not {"ask", "askSize", "bid", "bidSize"} & metadata.keys()
    policy = load(REVIEW_POLICY)
    assert policy["listing_mic"] == "XNAS" and policy["approval"] is None and policy["live_effective_at"] is None
    selection = cli("domains.opportunities.managed_open_evidence", ["audit"], 0)
    assert selection["body"]["execution_eligible_display_rows"] == 0
    checks = guard_checks(newest, spec, authority, now)
    assert before == [pin(path) for path in protected]
    print(json.dumps({
        "status": "NO_CURRENT_NYSE_OR_NASDAQ_EXECUTION_ENTITLEMENT_IN_PROJECT",
        "observed_at": now, "checked_05_source_id": authority["source_id"], "active_valuation_fields": fields,
        "actual_05_close_batches": {batch: {"dates": spec["dates"], "tickers": spec["tickers"]}
                                    for batch, spec in actual.items()},
        "positive_05_inspect": {"exit": valuation["exit"], "batch_id": newest, "row_count": len(valuation["body"]["rows"]),
                                "registered_at": receipt["registered_at"], "actual_source_received_at": raw_meta["response_received_at"]},
        "NYSE_JPM_archive": {"provider": "Yahoo", "archive": pin(jpm_path), "security_id": jpm["security_id"],
                             "vendor_price_label_at": jpm["vendor_last_price_label_at"],
                             "project_captured_at": jpm["bounded_project_archive_capture_at"], "meta_keys": sorted(metadata)},
        "original_01_current": {"eligible": selection["body"]["execution_eligible_display_rows"],
                                "status": selection["body"]["current_qualification_status"],
                                "current_policy_venue": policy["listing_mic"], "current_policy_approval": policy["approval"]},
        "opening_input_checks": checks, "original_files_unchanged": before,
        "network_requests": 0, "broker_calls": 0, "production_writes": 0,
    }, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
