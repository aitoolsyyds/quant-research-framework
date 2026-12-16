"""Review session valuations and export received native 01 decisions for managed 02."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from . import current_intake, store as opportunity
from domains.user_config import managed_open_sources as sources, managed_open_target as selection, managed_opening, replay
from performance import document, instant


CONTROL_DIR = selection.CONTROL_DIR.with_name("managed_open_01_evidence_candidate")


AUTHORITY = "01.managed_open_evidence_authority.v1"
RECEIPT = "01.native_managed_open_version_receipt.v1"
ROLE = "01_native_received_decision_versions"
JOURNAL = "01.current_managed_open_decisions.v1"
P1_CONTROL = "p1_native_fixture_only"
LIVE = "qualified_native_live_01"
require = replay.require
engine = sources.engine


def audit_current():
    """Use the original two-clock Portal read path. The display's status is not converted."""
    path = managed_opening.LOCAL_STATE / "opportunities.sqlite3"
    verified = current_intake.reviewed_records()
    view = opportunity.read_opportunities(path, scope="current")
    with closing(opportunity.connect(path, "ro")) as db:
        counts = [{"scope": row[0], "versions": row[1], "execution_eligible": row[2]} for row in db.execute(
            """SELECT scope, count(*), sum(json_extract(body,'$.card.execution_eligible') IS 1)
               FROM opportunity_version GROUP BY scope ORDER BY scope""")]
    result = []
    for row in view["items"]:
        card = row["card"]
        mark = card["close_reference"]
        result.append({"key": row["key"], "card_id": card["card_id"], "security_id": card["permanent_security_id"],
                       "path": card["path"], "decision": card["decision"], "time_mode": card["time_mode"],
                       "decision_as_of": card["decision_at"], "portal_imported_at": row["portal_imported_at"],
                       "issuer_first_publication_at": card["issuer_observation"]["first_publication_at"],
                       "issuer_local_observation_at": card["issuer_observation"]["local_observation_at"],
                       "listing_local_observation_at": card["listing_observed_at"], "price_reference": mark,
                       "formal_decision_received_at": card["formal_decision_received_at"],
                       "policy_approval": card["policy_approval"], "live_effective_at": card["policy_live_effective_at"],
                       "execution_eligible": card["execution_eligible"], "reason_codes": card["reason_codes"]})
    matched = [row for row in result if row["execution_eligible"]]
    return {"status": "NATIVE_DISPLAY_READ_ONLY", "current_display_only": result,
            "current_qualification_status": ("REQUIRES_NATIVE_AUTHORITY" if matched
                                             else "01_OPEN_NO_QUALIFIED_NATIVE_01_DECISION"),
            "source": str(path), "independently_pinned_research_cases": len(verified), "versions_by_scope": counts,
            "visible_cutoffs": [view["evidence_as_of"], view["portal_known_as_of"]],
            "execution_eligible_display_rows": len(matched), "exported_decisions": 0}


def reference(ref, scope):
    path = replay.PROJECT / ref["path"]
    require(scope != sources.CONTROL or path.is_relative_to(CONTROL_DIR), "01_OPEN_CONTROL_SOURCE_PATH")
    return managed_opening.pinned_json(path, ref["sha256"])


def evidence_authority(approval, publishers, run):
    entry = approval.get("open_01_evidence")
    require(entry, "01_OPEN_NO_QUALIFIED_NATIVE_SOURCE_APPROVED")
    scope = publishers["scope"]
    authority = reference(entry, scope)
    require(authority["schema"] == AUTHORITY and authority["scope"] == scope and authority["run_id"] == run and
            authority["purpose"] == selection.OPEN_DECISION_PURPOSE and authority["policy_id"] == approval["policy_id"]
            and authority["policy_sha256"] == approval["policy_sha256"] and
            authority["path"] == approval["policy_scope"] in {"value", "short_term"} and
            authority["producer_id"] not in {row["producer_id"] for row in publishers["publishers"].values()} and
            authority["public_key"] not in {row["public_key"] for row in publishers["publishers"].values()},
            "01_OPEN_SOURCE_RUN_SCOPE_OR_POLICY_INVALID")
    reviewer = selection.reviewer_for(publishers)
    require(authority["producer_id"] != reviewer["reviewer_id"] and authority["public_key"] != reviewer["public_key"],
            "01_OPEN_PUBLISHER_AND_02_REVIEWER_MUST_BE_INDEPENDENT")
    if scope == sources.CURRENT:
        require(authority["native_mode"] == LIVE and authority["native_policy"].get("approval") and
                authority["native_policy"].get("live_effective_at"), "01_OPEN_LIVE_POLICY_NOT_APPROVED")
    else:
        require(authority["native_mode"] == P1_CONTROL, "01_OPEN_UNKNOWN_CONTROL_POLICY")
    return authority


def signed_receipt(receipt_ref, authority, session, known, now):
    require(receipt_ref, "01_OPEN_NATIVE_RECEIPT_REQUIRED")
    signed = reference(receipt_ref, authority["scope"])
    require(set(signed) == {"producer_id", "payload", "signature"} and
            signed["producer_id"] == authority["producer_id"], "01_OPEN_WRONG_NATIVE_PUBLISHER")
    proof = signed["payload"]
    message, _ = document([ROLE, signed["producer_id"], proof])
    try:
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(authority["public_key"]))
        key.verify(bytes.fromhex(signed["signature"]), message.encode())
    except (ValueError, InvalidSignature) as error:
        raise replay.Rejected("01_OPEN_NATIVE_RECEIPT_SIGNATURE_INVALID") from error
    require(proof["schema"] == RECEIPT and proof["scope"] == authority["scope"] and
            proof["publisher"] == "01" and
            proof["purpose"] == authority["purpose"] and proof["run_id"] == authority["run_id"] and
            proof["session_date"] == session and proof["complete"] is True and
            instant(known) <= instant(proof["complete_through"]) <= instant(proof["attested_at"]) <= instant(now),
            "01_OPEN_RECEIPT_SCOPE_OR_ASOF_NOT_COVERED")
    return proof


def checked_native(row, authority, identity, received):
    if authority["native_mode"] == P1_CONTROL:
        # Invoke the existing P1 policy and capture verifier. Its outputs remain synthetic.
        expected = {item["card"]["card_id"]: item for item in opportunity.intake_synthetic()}
        record = expected.get(row["native_card_id"])
        require(record and record["card"]["instrument_id"] == identity["native_instrument_id"] and
                record["card"]["purpose"] == "synthetic_only" and record["card"]["path"] == authority["path"],
                "01_OPEN_CONTROL_NATIVE_P1_CARD_NOT_REPRODUCED")
        return record["card"], record["change"]
    package = reference(row["native_record"], authority["scope"])
    card, change = package["card"], package["change"]
    body = {key: item for key, item in card.items() if key != "card_id"}
    policy = authority["native_policy"]
    require(card["card_id"] == row["native_card_id"] == engine.hash_body(body) and card["publisher"] == "01" and
            card["purpose"] == authority["purpose"] and card["time_mode"] == "live" and
            card["run_id"] == authority["run_id"] and card["path"] == authority["path"] and
            card["strategy_id"] == authority["strategy_id"] and card["security_id"] == identity["security_id"] and
            card["instrument_id"] == identity["native_instrument_id"] and card["listing_mic"] == identity["listing_mic"]
            and card["policy_id"] == policy["id"] and card["policy_sha256"] == policy["sha256"] and
            card["policy_approval"] == policy["approval"] and instant(policy["live_effective_at"]) <=
            instant(card["decision_at"]) and card["formal_decision_received_at"] == received and
            card["order_authorization"] is False, "01_OPEN_NATIVE_CURRENT_RECORD_NOT_QUALIFIED")
    if card["decision"] == "candidate":
        require(card["execution_eligible"] is True and card["account_strategy_authorization"] and
                card["economic_evidence"] and card["supporting_evidence"] and "counter_evidence" in card and
                card["limit_approval"] and card["position_eligibility"], "01_OPEN_NATIVE_DECISION_INPUTS_INCOMPLETE")
        quote = card["execution_reference"]
        require(quote["kind"] == "point_in_time_executable_offer" and
                quote["price_basis"] == "unadjusted_USD_per_share" and quote["source_permission"] and
                quote["security_id"] == identity["security_id"] and quote["venue_mic"] == identity["listing_mic"] and
                quote["source_record_id"] and engine.decimal(quote["ask"]) > 0 and engine.decimal(quote["ask_size"]) > 0 and
                instant(quote["observed_at"]) <= instant(quote["available_at"]) <= instant(quote["project_received_at"])
                <= instant(card["decision_at"]) < instant(quote["valid_until"]),
                "01_OPEN_VALUATION_OR_LATE_QUOTE_CANNOT_SUPPORT_DECISION")
    return card, change


def visible_prefix(rows, known):
    previous = None
    previous_received = None
    visible = []
    for number, row in enumerate(rows, 1):
        received = instant(row["project_received_at"])
        require(type(row["version"]) is int and row["version"] == number and row["prior_native_card_id"] == previous,
                "01_OPEN_NATIVE_VERSION_CHAIN_GAP")
        require(previous_received is None or previous_received <= received, "01_OPEN_NATIVE_RECEIPT_CLOCK_INVALID")
        if received <= instant(known):
            visible.append(row)
        previous, previous_received = row["native_card_id"], received
    return visible


def exported_series(rows, authority, security, identity, session, cutoff, known, opening, scope):
    previous_id = None
    previous_native_id = None
    series = document([authority["run_id"], authority["strategy_id"], authority["path"], security])[1]
    candidates, events = {}, []
    for number, row in enumerate(visible_prefix(rows, known), 1):
        received = row["project_received_at"]
        native, change = checked_native(row, authority, identity, received)
        require(instant(native["decision_at"]) <= instant(row["available_at"]) <= instant(received) and
                instant(native["decision_at"]) <= instant(row["effective_at"]), "01_OPEN_NATIVE_RECEIPT_CLOCK_INVALID")
        if number > 1:
            require(change and change["supersedes"] == previous_native_id and change["replacement"] == native["card_id"]
                    and instant(change["effective_at"]) == instant(row["effective_at"]),
                    "01_OPEN_NATIVE_REVISION_EVENT_MISMATCH")
        state = "candidate" if native["decision"] == "candidate" else "withdrawn"
        require(state != "candidate" or native["buy_price_cap"] is not None or native.get("sell_price_floor") is not None,
                "01_OPEN_NATIVE_PRICE_CONDITIONS_MISSING")
        body = {"schema": selection.JUDGMENT_SCHEMA, "publisher": "01", "scope": scope,
                "purpose": selection.OPEN_DECISION_PURPOSE, "run_id": authority["run_id"],
                "strategy_id": authority["strategy_id"], "path": authority["path"], "security_id": security,
                "instrument_id": identity["instrument_id"], "listing_mic": identity["listing_mic"], "series_id": series,
                "decision": state, "execution_eligible": state == "candidate", "order_authorization": False,
                "decision_at": native["decision_at"], "effective_at": row["effective_at"], "available_at": row["available_at"],
                "project_received_at": received, "valid_until": native["valid_until"], "buy_price_cap": native["buy_price_cap"],
                "sell_price_floor": native.get("sell_price_floor"), "version": number, "supersedes_card_id": previous_id,
                "native_card_id": native["card_id"], "native_snapshot_sha256": native["snapshot_sha256"]}
        normalized = body | {"card_id": engine.hash_body(body)}
        events.append({key: normalized[key] for key in ("card_id", "version", "supersedes_card_id", "effective_at",
                      "available_at", "project_received_at")} | {"state": state, "native_card_id": native["card_id"]})
        if state == "candidate":
            candidates[normalized["card_id"]] = normalized
        previous_id, previous_native_id = normalized["card_id"], native["card_id"]
    visible_at_decision = [event for event in events if max(instant(event["effective_at"]),
                           instant(event["project_received_at"])) <= instant(cutoff)]
    require(visible_at_decision and visible_at_decision[-1]["state"] == "candidate",
            "01_OPEN_NO_PUBLISHABLE_DECISION_AT_02_CUTOFF")
    card = candidates[visible_at_decision[-1]["card_id"]]
    native_journal = {"publisher": "01", "scope": scope, "run_id": authority["run_id"],
                      "purpose": selection.OPEN_DECISION_PURPOSE, "session_date": session,
                      "security_id": security, "strategy_id": authority["strategy_id"], "path": authority["path"],
                      "series_id": series, "complete_through": known, "events": events}
    check = selection.card_chain()
    before = check(native_journal, card, instant(cutoff))
    latest = check(native_journal, card, instant(known))
    require(instant(opening) < min(instant(card["valid_until"]), before, latest),
            "01_OPEN_VERSION_EXPIRES_OR_IS_SUPERSEDED_BEFORE_OPEN")
    return {"card": card, "journal": native_journal}


def build(state, run, session, cutoff, known, securities, receipt_ref, *, control_registry=None, control_sha=None):
    """Build decision/journal documents. Authority is selected by the original managed run."""
    require(control_registry is None or state.is_relative_to(CONTROL_DIR), "01_OPEN_CONTROL_STATE_REQUIRED")
    origin, approval, publishers, _ = sources.run_approval(state, run, control_registry=control_registry,
                                                           control_sha=control_sha)
    authority = evidence_authority(approval, publishers, run)
    opening, closes = sources.session_times(origin, session)
    store = replay.shared_store(state / "policies.sqlite3")
    require(publishers["scope"] != sources.CURRENT or store.clock_basis == "wall_clock_utc",
            "01_OPEN_ACTUAL_RECEIVER_CLOCK_REQUIRED")
    now = store.now()
    require(instant(cutoff) <= instant(known) <= instant(now) < instant(opening),
            "01_OPEN_EXPORT_CUTOFF_OUTSIDE_WINDOW")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        configuration, pinned_policy, _, _ = sources.native.context(store, db, run, approval["policy_id"], approval, closes)
        policy = replay.effective(store, db, approval["policy_scope"], cutoff)
        require(configuration["strategy_id"] == authority["strategy_id"] and pinned_policy == policy and
                policy["config_id"] == approval["policy_id"] and document(policy)[1] == approval["policy_sha256"],
                "01_OPEN_USER_POLICY_VERSION_CHANGED")
        replay.effective(store, db, approval["policy_scope"], now, expected=policy)
    decisions = received_decisions(authority, session, cutoff, known, opening, now, securities, receipt_ref)
    return {"schema": JOURNAL, "publisher": "01", "scope": publishers["scope"], "run_id": run,
            "session_date": session, "decisions": decisions, "source_receipt_sha256": receipt_ref["sha256"]}


def received_decisions(authority, session, cutoff, known, opening, now, securities, receipt_ref):
    """Replay a signed 01 receipt within the already-verified managed run."""
    signed = signed_receipt(receipt_ref, authority, session, known, now)
    identities = authority["identities"]
    require(securities and securities <= signed["versions"].keys() and securities <= identities.keys(),
            "01_OPEN_NATIVE_VERSIONS_OR_IDENTITIES_INCOMPLETE")
    require(all(engine.ID_PATTERN.fullmatch(security) and identities[security]["security_id"] == security and
                identities[security]["listing_mic"] in {"XNAS", "XNYS"} for security in securities),
            "01_OPEN_NATIVE_PERMANENT_SECURITY_ID_MISMATCH")
    return {
        security: exported_series(signed["versions"][security], authority, security, identities[security], session,
                                  cutoff, known, opening, authority["scope"])
        for security in sorted(securities)
    }


def main():
    from . import session_bound_research

    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_subparsers(dest="operation", required=True)
    operations.add_parser("audit", help="Read the current 01 intake and its qualification status.")
    review = operations.add_parser("review-close", help="Prepare an unsigned prior-close valuation review.")
    session_bound_research.add_arguments(review)
    args = parser.parse_args()
    if args.operation == "review-close":
        return session_bound_research.run_cli(args)
    try:
        result = audit_current()
    except (ValueError, TypeError, OSError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}))
        return 2
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
