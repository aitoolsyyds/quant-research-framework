"""Append the reviewed 01 WMT/MSFT cards to the existing local opportunity history."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from ..historical_performance.admitted import managed_database
from . import store


PROOF = store.RESEARCH / "wave32/moderator_canonical"
SNAPSHOTS = store.RESEARCH.parent / "selection/wave26"
VERSION = "xnas-common-review-v1"
POLICY = "US_XNAS_COMMON_REVIEW_V1"
PROOF_SHA = "1c31a56aff46f8eb3cfce0b2503b32cfe6fc70713c92b264726c7e45a85b87a7"
SNAPSHOT_SHAS = {
    "WMT": "999f38034669c78470033e914c84ad61eb580f38d379d3ed6d524818404ed2b4",
    "MSFT": "1f170f68b590e1bec591b032a3c5840ef26bcf4b054700f95bf924b1e70f2c87",
}
CARD_SHAS = {
    ("WMT", "value"): "0a5bdf5b13e5827bdbe0a84d56d11f9a3a92e9e4681cd0daa1214f5307168b92",
    ("WMT", "short_term"): "fa9aad45a958dbeb855a5bb1e734a72d2484106361ae869c2729ffc315263e3a",
    ("MSFT", "value"): "7495d8e490afe7e15591eaf28a48fa8db04cd6b6f7664e5f349e6df0097338d0",
    ("MSFT", "short_term"): "8b124ed68fb6248a94637de2734f42ad87280b8307bf9d2fb408962136659c68",
}
TITLES = {"WMT": "Walmart（沃尔玛）", "MSFT": "Microsoft（微软）"}
EMPTY = ("reported_close", "case_buy_price_cap", "buy_price_cap", "valid_until", "firm_ask", "ask_size_shares",
         "quote_project_received_at", "account_strategy_authorization", "formal_decision_received_at",
         "policy_approval", "policy_live_effective_at", "analysis_target", "order")


def reviewed_records():
    verified = store.read(PROOF / "verification.json", PROOF_SHA)
    store.require(verified["status"] == "PASS" and verified["policy_approval"] is None
                  and verified["real_executable_cards"] == verified["new_02_targets"] == verified["orders"] == 0,
                  "CURRENT_OPPORTUNITY_UNREVIEWED_PROOF")
    cards = {}
    for symbol, snapshot_sha in SNAPSHOT_SHAS.items():
        snapshot_path = SNAPSHOTS / f"{symbol}_native_05_snapshot.json"
        snapshot = store.read(snapshot_path, snapshot_sha)
        evidence = snapshot["evidence"]
        listing = evidence["LISTING"]["data"]
        issuer = evidence["RECENT_OFFICIAL_ISSUER_EVENT"]["data"]
        observed = max(store.iso(row["data"]["ingested_at"]) for row in evidence.values())
        for path in ("value", "short_term"):
            name = PROOF / f"{symbol}_{path}_current.json"
            envelope = store.read(name, CARD_SHAS[symbol, path])
            card = envelope["card"]
            claimed_mark = card["close_reference"]
            store.require(card == verified["real_cards"][symbol][path] and envelope["change"] is None
                          and card["card_id"] == store.digest({k: v for k, v in card.items() if k != "card_id"})
                          and card["snapshot_sha256"] == snapshot["snapshot_sha256"]
                          == store.digest({k: v for k, v in snapshot.items() if k != "snapshot_sha256"})
                          and card["policy_id"] == POLICY and card["policy_version"] == 1 and card["publisher"] == "01"
                          and card["symbol"] == symbol and card["path"] == path and card["time_mode"] == "replay"
                          and card["instrument_id"] == snapshot["instrument_id"]
                          and card["decision_at"] == snapshot["as_of"] == verified["evidence_cutoff_at"]
                          and card["exchange_mic"] == listing["payload"]["exchange_mic"] == "XNAS"
                          and card["listing_observed_at"] == listing["ingested_at"]
                          and card["eligibility_scope"] == "case_listing_only" and card["eligible_case"] is True
                          and card["issuer_observation"]["source_url"] == issuer["source"]["url"]
                          and card["issuer_observation"]["local_observation_at"] == issuer["ingested_at"]
                          and card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
                          and all(card[key] is None for key in EMPTY)
                          and claimed_mark["use"] == "valuation_reference_only"
                          and claimed_mark["security_id"] == card["permanent_security_id"]
                          and store.iso(claimed_mark["project_05_registered_at"]) <= store.iso(card["decision_at"])
                          and observed <= store.iso(card["decision_at"]),
                          "CURRENT_OPPORTUNITY_ORIGINAL_BINDING_MISMATCH")
            key = f"{store.CURRENT_PREFIX}{symbol.lower()}-{path}"
            # The persisted research scope stays historical. The current tab is a view of this namespace.
            cards[key] = {"scope": "historical", "key": key, "title": TITLES[symbol], "symbol": symbol,
                          "card": card, "change": None, "evidence": list(evidence.values()), "evidence_mode": "replay",
                          "source_capture_at": observed, "source_capture_kind": "verified_current_research_replay",
                          "source_artifact": str(name.relative_to(store.PROJECT)),
                          "snapshot_artifact": str(snapshot_path.relative_to(store.PROJECT)),
                          "current_input_version": VERSION, "current_review_sha256": PROOF_SHA}
    return cards


def verify_visible(records, *, complete=False):
    if not records:
        return
    try:
        expected = reviewed_records()
        keys = {row["key"] for row in records}
        stamps = {row["portal_imported_at"] for row in records}
        store.require(len(stamps) == 1 and len(keys) == len(records) and (not complete or keys == expected.keys()),
                      "CURRENT_OPPORTUNITY_VERSION_SET_MISMATCH")
        for row in records:
            saved = {k: v for k, v in row.items() if k != "portal_imported_at"}
            store.require(saved == expected[row["key"]]
                          and store.iso(row["card"]["decision_at"]) <= store.iso(row["portal_imported_at"]),
                          "CURRENT_OPPORTUNITY_VERSION_BINDING_MISMATCH")
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise ValueError("OPPORTUNITY_INTEGRITY_MISMATCH") from error


def append(path):
    store.require(path.is_file(), "CURRENT_OPPORTUNITY_REQUIRES_MANAGED_STORE")
    records = reviewed_records()
    with closing(store.connect(path, "rw")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        existing = [store.verified_row(row) for row in db.execute(
            "SELECT * FROM opportunity_version WHERE scope='historical' AND substr(key,1,?)=?",
            (len(store.CURRENT_PREFIX), store.CURRENT_PREFIX))]
        if existing:
            verify_visible(existing, complete=True)
            imported, inserted = existing[0]["portal_imported_at"], 0
        else:
            imported = store.now()
            for row in records.values():
                card, raw = row["card"], json.dumps(row, ensure_ascii=False, sort_keys=True)
                decision = store.iso(card["decision_at"])
                store.require(decision <= imported, "CURRENT_OPPORTUNITY_IMPORT_BEFORE_EVIDENCE")
                db.execute("INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)",
                           (card["card_id"], row["scope"], row["key"], decision, imported, store.digest(row), raw))
            inserted = len(records)
    return {"inserted": inserted, "input_version": VERSION, "portal_first_available_at": imported,
            "cards": {key: row["card"]["card_id"] for key, row in records.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = append(managed_database(args.state_dir, "opportunities.sqlite3"))
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
