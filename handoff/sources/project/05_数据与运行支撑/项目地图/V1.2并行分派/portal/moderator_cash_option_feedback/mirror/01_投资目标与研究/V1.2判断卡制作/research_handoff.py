"""Publish 05 point-in-time evidence and consume it in 01's test-policy judgment card."""
import argparse
from collections import defaultdict
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


P1 = Path(__file__).resolve().parents[2] / "05_数据与运行支撑/项目地图/V1.2_P1共用测试包_1.0.0"
SPEC = spec_from_file_location("p1_contract", P1 / "verify.py")
p1 = module_from_spec(SPEC)
SPEC.loader.exec_module(p1)
MARK = "synthetic_only"


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_time(value):
    p1.require(isinstance(value, str) and value.endswith("Z")
               and FormatChecker().conforms(value, "date-time"), "FIELD_INVALID")


def publish(cutoff, manifest):
    validate_time(cutoff)
    p1.require(p1.file_checksum(P1 / "manifest.json") == manifest, "MANIFEST_HASH_MISMATCH")
    p1.check_hashes(P1, p1.read(P1 / "manifest.json"))
    packet = p1.read(P1 / "fixture.json")
    validator = Draft202012Validator(p1.read(P1 / "contract.schema.json"),
                                    format_checker=FormatChecker())
    index = p1.validate(packet, validator)
    families = defaultdict(list)
    for row in packet["records"]["evidence"]:
        source = row["data"]
        p1.require(source["instrument_id"] in index, "SECURITY_ID_CONFLICT")
        families[(source["instrument_id"], source["document_id"])].append(row)
    evidence = []
    for _, revisions in sorted(families.items()):
        try:
            latest = p1.evidence_at(revisions, cutoff, "replay")
        except p1.Rejection as exc:
            if str(exc) == "EVIDENCE_UNAVAILABLE":
                continue
            raise
        evidence.append(index[latest])
    body = {"publisher": "05", "purpose": MARK, "cutoff": cutoff,
            "p1_manifest_sha256": manifest, "evidence": evidence}
    return {**body, "content_sha256": digest(body)}


def judge(snapshot, expected_hash, *, instrument, path, previous=None):
    body = dict(snapshot)
    claimed_hash = body.pop("content_sha256", None)
    p1.require(digest(body) == claimed_hash == expected_hash, "EVIDENCE_SNAPSHOT_HASH_MISMATCH")
    p1.require(body["publisher"] == "05" and body["purpose"] == MARK, "SCOPE_MISMATCH")
    validate_time(body["cutoff"])
    rows = [r for r in body["evidence"] if r["data"]["instrument_id"] == instrument]
    for row in rows:
        p1.require(p1.evidence_at([row], body["cutoff"], "replay") == row["id"], "EVIDENCE_UNAVAILABLE")
    evidence = [r["id"] for r in rows]
    # This policy is the fixed case from P1. Its threshold is confined to test instruments.
    valid_until = "2026-12-08T20:00:00Z"
    qualifying = (path == "value" and instrument == "SIM-US-001" and "DISCLOSURE-V1" in evidence
                  and p1.time(body["cutoff"]) < p1.time(valid_until))
    card = {"publisher": "01", "purpose": MARK, "test_policy": "P1_DISCLOSURE_01",
            "instrument_id": instrument, "path": path, "decision_at": body["cutoff"],
            "snapshot_sha256": claimed_hash, "evidence_ids": evidence,
            "decision": "candidate" if qualifying else "insufficient_evidence",
            "buy_price_cap": "10.50" if qualifying else None, "currency": "USD",
            "valid_until": valid_until if qualifying else None,
            "counter_evidence": ["price_above_cap"] if qualifying else ["required_path_evidence_missing"],
            "invalidation_rule": "withdraw_if_revision_invalidates_evidence"}
    card["card_id"] = digest(card)
    change = None
    if previous is not None:
        prior_body = dict(previous)
        prior_id = prior_body.pop("card_id", None)
        p1.require(digest(prior_body) == prior_id, "PREVIOUS_CARD_HASH_MISMATCH")
        p1.require(previous["instrument_id"] == instrument and previous["path"] == path
                   and p1.time(previous["decision_at"]) < p1.time(card["decision_at"]),
                   "PREVIOUS_CARD_SCOPE_MISMATCH")
        if previous["decision"] == "candidate" and not qualifying:
            change = {"action": "withdraw", "supersedes": previous["card_id"],
                      "replacement": card["card_id"], "effective_at": card["decision_at"]}
    return {"card": card, "change": change}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    pub = sub.add_parser("publish")
    pub.add_argument("--manifest-sha256", required=True)
    pub.add_argument("--cutoff", required=True)
    dec = sub.add_parser("judge")
    dec.add_argument("--snapshot", type=Path, required=True)
    dec.add_argument("--snapshot-sha256", required=True)
    dec.add_argument("--instrument", default="SIM-US-001")
    dec.add_argument("--path", choices=("value", "short_term"), required=True)
    dec.add_argument("--previous", type=Path)
    args = parser.parse_args()
    if args.action == "publish":
        result = publish(args.cutoff, args.manifest_sha256)
    else:
        previous = p1.read(args.previous)["card"] if args.previous else None
        result = judge(p1.read(args.snapshot), args.snapshot_sha256, instrument=args.instrument,
                       path=args.path, previous=previous)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
