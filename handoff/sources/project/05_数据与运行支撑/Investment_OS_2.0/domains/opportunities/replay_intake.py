"""Explicit local intake for the independently reproduced V2 research cards."""

import argparse
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from domains.control import storage


PROOF = Path(__file__).with_name("DISPLAY_SOURCE_REVIEW.json")
PROOF_SHA = "e5a20e50d4664dd2134948fd30fea131493403aa7a48b2e683d76a826431201f"
VERSION = "xnas-common-review-v2"
POLICY_SHA = "7ee52ed322e2e3169a08f06c1c48b15aa14a0053c9e47d550ce8c6469b10fb63"
TABLE = "opportunity_replay_version"
SCHEMA = """
CREATE TABLE IF NOT EXISTS opportunity_replay_version (
    card_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL CHECK(scope = 'research_replay'),
    key TEXT NOT NULL,
    decision_time TEXT NOT NULL,
    imported_at TEXT NOT NULL,
    model_fingerprint TEXT NOT NULL,
    body TEXT NOT NULL,
    UNIQUE(scope, key, decision_time)
)
"""


def artifact(ref):
    name = ref["path"]
    if type(name) is not str or Path(name).is_absolute():
        raise ValueError("REPLAY_OPPORTUNITY_SOURCE_OUTSIDE_PROJECT")
    data = storage.read_project_file(name, "REPLAY_OPPORTUNITY_SOURCE_OUTSIDE_PROJECT")
    if sha256(data).hexdigest() != ref["sha256"]:
        raise ValueError("SOURCE_FILE_HASH_MISMATCH")
    return json.loads(data)


def reviewed_records():
    from . import store
    from .current_intake import EMPTY, TITLES

    review = store.read(PROOF, PROOF_SHA)
    checked_at = store.iso(review["reviewed_at"])
    controller = artifact(review["controller_research_review"])
    store.require(review["status"] == "SOURCE_ARTIFACTS_INDEPENDENTLY_REBUILT_FOR_REPLAY_DISPLAY_CANDIDATE"
                  and controller["status"] == "RESEARCH_ENTRY_V1_AND_REAL_V2_COMPATIBLE_PRIVATE"
                  and controller["routed_entry_sha256"] == review["routed_01_sha256"]
                  and controller["new_formal_targets"] == controller["new_orders"] == 0
                  and review["cards"].keys() == controller["cards"].keys() == TITLES.keys()
                  and store.iso(controller["at"]) <= checked_at, "REPLAY_OPPORTUNITY_UNREVIEWED_PROOF")
    result = {}
    for symbol, inputs in review["cards"].items():
        snapshot = artifact(inputs["snapshot"])
        evidence = snapshot["evidence"]
        observed = max(store.iso(row["data"]["ingested_at"]) for row in evidence.values())
        market = evidence["LISTING"]["data"]
        admitted = controller["cards"][symbol]
        store.require(inputs["cards"].keys() == admitted["checks"].keys() == {"value", "short_term"},
                      "REPLAY_OPPORTUNITY_REVIEW_SET_MISMATCH")
        for route, ref in inputs["cards"].items():
            envelope = artifact(ref)
            card = envelope["card"]
            mark = card["close_reference"]
            cutoff = store.iso(card["decision_at"])
            store.require(ref["sha256"] == admitted["checks"][route]["actual_cutoff_card_sha256"]
                          and admitted["checks"][route]["02"] == {"status": "REJECTED",
                                                                  "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"}
                          and card["card_id"] == store.digest({k: v for k, v in card.items() if k != "card_id"})
                          and card["snapshot_sha256"] == snapshot["snapshot_sha256"]
                          == store.digest({k: v for k, v in snapshot.items() if k != "snapshot_sha256"})
                          and cutoff == store.iso(snapshot["as_of"]) == store.iso(admitted["actual_evidence_cutoff"])
                          and card["publisher"] == "01" and card["policy_id"] == "US_XNAS_COMMON_REVIEW_V2"
                          and card["policy_version"] == 2 and card["policy_sha256"] == POLICY_SHA
                          and envelope["change"] is None and card["time_mode"] == "replay"
                          and card["symbol"] == market["payload"]["symbol"] == symbol and card["path"] == route
                          and card["instrument_id"] == snapshot["instrument_id"]
                          and card["listing_observed_at"] == market["ingested_at"]
                          and card["exchange_mic"] == market["payload"]["exchange_mic"] == "XNAS"
                          and card["eligible_case"] is True and card["eligibility_scope"] == "case_listing_only"
                          and card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
                          and all(card[key] is None for key in EMPTY) and mark["use"] == "valuation_reference_only"
                          and mark["session_date"] == admitted["latest_session_closed_at_evidence_cutoff"]
                          and mark["security_id"] == card["permanent_security_id"]
                          and mark["mark_sha256"] == admitted["mark_sha256"]
                          and store.iso(mark["actual_source_received_at"]) <= store.iso(mark["project_05_registered_at"])
                          <= cutoff <= checked_at and observed <= cutoff, "REPLAY_OPPORTUNITY_SOURCE_BINDING_MISMATCH")
            key = f"{store.REPLAY_PREFIX}{symbol.lower()}-{route}"
            result[key] = {"scope": store.REPLAY_SCOPE, "key": key, "title": TITLES[symbol], "symbol": symbol,
                           "card": card, "change": None, "evidence": list(evidence.values()), "evidence_mode": "replay",
                           "source_capture_at": observed, "source_capture_kind": "verified_current_research_replay",
                           "source_artifact": ref["path"], "snapshot_artifact": inputs["snapshot"]["path"],
                           "current_input_version": VERSION, "current_review_sha256": PROOF_SHA,
                           "replay_reviewed_at": checked_at}
    return result


def visible_rows(db, evidence_cutoff, known_cutoff):
    from . import store

    table = db.execute("SELECT type FROM sqlite_schema WHERE name=?", (TABLE,)).fetchone()
    if table is None:
        return ()
    store.require(table["type"] == "table", "OPPORTUNITY_INTEGRITY_MISMATCH")
    return db.execute(
        """SELECT * FROM opportunity_replay_version WHERE scope=? AND decision_time<=? AND imported_at<=?
           ORDER BY key,decision_time""", (store.REPLAY_SCOPE, evidence_cutoff, known_cutoff)).fetchall()


def verify_visible(records, expected=None):
    from . import store

    if not records:
        return
    try:
        approved = reviewed_records() if expected is None else expected
        store.require({row["key"] for row in records} == approved.keys() and len(records) == len(approved)
                      and len({row["portal_imported_at"] for row in records}) == 1, "REPLAY_OPPORTUNITY_SET_MISMATCH")
        for row in records:
            saved = {k: v for k, v in row.items() if k not in {"portal_imported_at", "replay_registered_at"}}
            imported = store.iso(row["portal_imported_at"])
            store.require(saved == approved[row["key"]] and imported == row["replay_registered_at"]
                          and store.iso(row["card"]["decision_at"]) <= store.iso(row["replay_reviewed_at"])
                          <= imported, "REPLAY_OPPORTUNITY_TIME_OR_BODY_MISMATCH")
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise ValueError("OPPORTUNITY_INTEGRITY_MISMATCH") from error


def append(path):
    from . import store

    store.require(path.is_file() and not path.is_symlink(), "REPLAY_OPPORTUNITY_REQUIRES_MANAGED_STORE")
    records = reviewed_records()
    with closing(store.connect(path, "rw")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        store.require(db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='opportunity_version'").fetchone(),
                      "REPLAY_OPPORTUNITY_REQUIRES_MANAGED_STORE")
        db.execute(SCHEMA)
        existing = [store.verified_row(row) for row in db.execute("SELECT * FROM opportunity_replay_version")]
        if existing:
            verify_visible(existing, records)
            imported, inserted = existing[0]["portal_imported_at"], 0
        else:
            imported = store.now()
            for item in records.values():
                card = item["card"]
                decision = store.iso(card["decision_at"])
                store.require(decision <= item["replay_reviewed_at"] <= imported, "REPLAY_BEFORE_SOURCE_REVIEW")
                row = {**item, "replay_registered_at": imported}
                raw = json.dumps(row, ensure_ascii=False, sort_keys=True)
                db.execute("INSERT INTO opportunity_replay_version VALUES(?,?,?,?,?,?,?)",
                           (card["card_id"], row["scope"], row["key"], decision, imported, store.digest(row), raw))
            inserted = len(records)
    return {"inserted": inserted, "input_version": VERSION, "portal_first_available_at": imported,
            "cards": {key: row["card"]["card_id"] for key, row in records.items()}}


def main():
    from ..historical_performance.admitted import managed_database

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
