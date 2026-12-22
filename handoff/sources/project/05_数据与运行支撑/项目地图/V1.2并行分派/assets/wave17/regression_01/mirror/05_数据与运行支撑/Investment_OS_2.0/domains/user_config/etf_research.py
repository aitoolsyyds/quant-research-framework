"""Verify approved ETF historical research inputs. Retail policy activation is separate."""
from collections import defaultdict
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

from . import replay


CATALOG = Path(__file__).with_name("etf_research_packets.json")
CATALOG_SHA256 = "4d97bf3d64bd49a262d9fb0deeb5d371a2fe4eff3323472d933c2a2b4d3af343"
APPROVAL_TYPE = "isolated_test_record"
SCOPE = "managed_etf_historical_paper_only"
KEY = "etf"
require = replay.require
engine = replay.engine
utc = engine.utc
document = replay.document


def sealed(ref):
    path = (replay.PROJECT / ref["path"]).resolve()
    require(path.is_relative_to(replay.PROJECT), "ETF_SOURCE_PATH_OUTSIDE_PROJECT")
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "ETF_APPROVED_SOURCE_CHANGED", file=path.name)
    return raw


def registry_row(digest):
    raw = CATALOG.read_bytes()
    require(sha256(raw).hexdigest() == CATALOG_SHA256, "ETF_APPROVAL_CATALOG_HASH_MISMATCH")
    catalog = json.loads(raw)
    require(catalog["schema"] == "03.etf_historical_registry.v1", "ETF_APPROVAL_CATALOG_INVALID")
    row = catalog["packets"].get(digest)
    require(row is not None, "ETF_HISTORICAL_PACKET_NOT_APPROVED", packet_sha256=digest)
    require(row["packet"]["sha256"] == digest, "ETF_APPROVAL_PACKET_ID_MISMATCH")
    return row


def approved_at(row, when):
    proof = json.loads(sealed(row["approval"]))
    source = json.loads(sealed(proof["authority_receipt"]))
    require(source["kind"] == APPROVAL_TYPE and source["decision"] == "approve"
            and source["scope"] == SCOPE and source["live_order_authority"] is False
            and isinstance(source["record_id"], str) and bool(source["record_id"].strip())
            and source["record_id"] == proof["authority_record_id"]
            and source["approved_terms_sha256"] == document(proof["terms"])[1],
            "ETF_USER_APPROVAL_REQUIRED")
    terms = proof["terms"]
    require(terms["scope"] == SCOPE and terms["live_order_authority"] is False
            and terms["packet_sha256"] == row["packet"]["sha256"]
            and terms["evidence_sha256"] == row["evidence"]["sha256"]
            and utc(source["recorded_at"]) <= utc(terms["effective_at"]) <= utc(when) < utc(terms["expires_at"]),
            "ETF_APPROVAL_SCOPE_OR_CLOCK_INVALID")
    return terms


def bind_policy(policy, provenance, capital):
    require(policy["config_id"] == provenance["approved_policy_id"]
            and document(policy)[1] == provenance["approved_policy_sha256"],
            "ETF_APPROVED_POLICY_VERSION_MISMATCH")
    require(capital <= engine.decimal(provenance["approved_capital_limit"]), "ETF_APPROVED_CAPITAL_EXCEEDED")


def recheck_authority(provenance, when):
    row = registry_row(provenance["packet_sha256"])
    require(row["approval"] == provenance["etf_approval"]
            and row["evidence"] == provenance["etf_evidence"], "ETF_APPROVAL_VERSION_CHANGED")
    approved_at(row, when)


def index(rows, key):
    result = {key(row): row for row in rows}
    require(len(result) == len(rows), "ETF_DUPLICATE_EVIDENCE")
    return result


def known(row, at, version, reason):
    require(row["source_version"] == version and row["received_at"] is not None
            and utc(row["observed_at"]) <= utc(row["received_at"]) <= utc(at), reason)


def member_at(member, at, version):
    require(member["asset_class"] == "ETF" and engine.ID_PATTERN.fullmatch(member["security_id"])
            and member["currency"] == "USD" and member["unit"] == "one_fund_share"
            and isinstance(member["listing_mic"], str) and len(member["listing_mic"]) == 4,
            "ETF_ASSET_IDENTITY_MISMATCH")
    known(member, at, version, "ETF_MEMBERSHIP_NOT_RECEIVED")
    require(utc(member["effective_at"]) <= utc(at) < utc(member["expires_at"]), "ETF_MEMBERSHIP_NOT_EFFECTIVE")


def marks_at(grid, at, members, marks, version):
    for instrument, value in grid.items():
        mark = marks.get((instrument, utc(at)))
        require(instrument in members and mark is not None, "ETF_VALUATION_SOURCE_MISSING")
        known(mark, at, version, "ETF_VALUATION_NOT_RECEIVED")
        require(mark["basis"] == "vendor_split_normalized" and mark["currency"] == "USD"
                and mark["unit"] == "one_fund_share" and mark["raw_share_factor"] == "1"
                and utc(mark["observed_at"]) <= utc(at)
                and engine.decimal(mark["price"]) == engine.decimal(value), "ETF_VALUATION_INPUT_MISMATCH")


def validate_packet(packet, evidence):
    config = packet["config"]
    versions = evidence["source_versions"]
    require(evidence["schema"] == "03.etf_historical_evidence.v1"
            and set(versions) == {"calendar", "membership", "ratings", "targets", "quotes", "marks", "dividends"}
            and all(isinstance(value, str) and value.strip() for value in versions.values()),
            "ETF_EVIDENCE_VERSION_INVALID")
    members = index(evidence["members"], lambda row: row["security_id"])
    marks = index(evidence["marks"], lambda row: (row["security_id"], utc(row["as_of"])))
    targets = index(evidence["target_receipts"], lambda row: row["target_id"])
    sessions = index(evidence["sessions"], lambda row: row["session_date"])
    require(members and len(targets) == len(packet["periods"]), "ETF_EVIDENCE_COVERAGE_MISMATCH")
    previous = None
    for period in packet["periods"]:
        ref = period["target"]
        target = ref["target"]
        _, previous, weights = engine.checked_target(ref, period["open_at"], config, previous)
        decision, execution = target["decision_at"], period["open_at"]
        for cut in (execution, period["close_at"]):
            day = utc(cut).date().isoformat()
            session = sessions.get(day)
            require(session is not None, "ETF_HISTORICAL_SESSION_MISSING")
            known(session, cut, versions["calendar"], "ETF_HISTORICAL_SESSION_NOT_RECEIVED")
            begin, end = utc(session["open_at"]), utc(session["close_at"])
            require(begin.date().isoformat() == end.date().isoformat() == day and begin < end
                    and utc(cut) in (begin, end), "ETF_HISTORICAL_SESSION_CUT_INVALID")
        require(target["session_date"] == utc(execution).date().isoformat(), "ETF_TARGET_SESSION_MISMATCH")
        for member in members.values():
            member_at(member, decision, versions["membership"])
        if weights:
            require(utc(execution) == utc(sessions[target["session_date"]]["open_at"]), "ETF_TARGET_NOT_AT_SESSION_OPEN")
        receipt = targets.get(ref["target_id"])
        require(receipt is not None and receipt["publisher"] == "02", "ETF_02_TARGET_RECEIPT_MISSING")
        known(receipt, execution, versions["targets"], "ETF_TARGET_NOT_RECEIVED")
        require(utc(decision) <= utc(receipt["observed_at"]) and utc(receipt["received_at"]) < utc(execution),
                "ETF_TARGET_RECEIPT_CLOCK_INVALID")
        ratings = index(receipt["ratings"], lambda row: row["security_id"])
        require(set(ratings) == set(weights) and set(ratings) <= set(members), "ETF_TARGET_MEMBER_OR_RATING_MISMATCH")
        scores = {row["security_id"]: Decimal(row["score"]) for row in target["positions"]}
        for key, rating in ratings.items():
            known(rating, decision, versions["ratings"], "ETF_RATING_NOT_RECEIVED")
            require(rating["definition_version"] == target["definition_version"]
                    and utc(rating["input_received_at"]) <= utc(rating["observed_at"])
                    and scores[key].is_finite() and Decimal(rating["score"]) == scores[key],
                    "ETF_RATING_BINDING_MISMATCH")
        marks_at(period["open_prices"], execution, members, marks, versions["marks"])
        marks_at(period["close_prices"], period["close_at"], members, marks, versions["marks"])
    dividends = index(evidence["dividends"], lambda row: row["event_id"])
    require(set(dividends) == {row["event_id"] for row in packet["dividend_events"]},
            "ETF_DIVIDEND_EVIDENCE_COVERAGE_MISMATCH")
    for event in packet["dividend_events"]:
        row = dividends[event["event_id"]]
        known(row, event["ex_at"], versions["dividends"], "ETF_DIVIDEND_NOT_RECEIVED")
        require(event["security_id"] in members and row["source_terms_sha256"] == document(row["issuer_terms"])[1]
                and event["evidence_sha256"] == document(row)[1]
                and {key: row["issuer_terms"][key] for key in event if key != "evidence_sha256"}
                == {key: value for key, value in event.items() if key != "evidence_sha256"},
                "ETF_DIVIDEND_EVIDENCE_MISMATCH")


def approved_packet(raw, digest, when):
    row = registry_row(digest)
    require(sealed(row["packet"]) == raw, "ETF_APPROVED_PACKET_BYTES_MISMATCH")
    approval = approved_at(row, when)
    packet = json.loads(raw)
    config = packet["config"]
    require(config["asset_class"] == "ETF" and config["scope"] == engine.SCOPE
            and config["account_id"] == replay.ACCOUNT and config["currency"] == "USD"
            and config["strategy_id"] == approval["strategy_id"]
            and config["fee_bps"] == approval["fee_bps"]
            and config["etf_model_terms"]["share_increment"] == approval["share_increment"]
            and packet["source_bindings"]["sha256"] == row["evidence"]["sha256"]
            and "portal_policy" not in config and not config.get("model_basis") and bool(packet["periods"])
            and utc(packet["periods"][-1]["close_at"]) < utc(when),
            "ETF_APPROVED_STRATEGY_OR_TERMS_MISMATCH")
    engine.etf_share_increment(config)
    evidence = json.loads(sealed(row["evidence"]))
    validate_packet(packet, evidence)
    return packet, {"purpose": SCOPE, "scope": engine.SCOPE, "packet_sha256": digest,
                    "catalog_sha256": CATALOG_SHA256, "historical_experiment_id": config["strategy_id"],
                    "source_run_id": engine.hash_body(packet), "policy_scope": KEY, "etf_approval": row["approval"],
                    "etf_evidence": row["evidence"], "approved_policy_id": approval["policy_id"],
                    "approved_policy_sha256": approval["policy_sha256"],
                    "approved_capital_limit": approval["capital_limit"], "approved_venues": approval["venues"]}


def validate_fills(packet, events, provenance):
    evidence = json.loads(sealed(provenance["etf_evidence"]))
    quotes = index(evidence["quotes"], lambda row: (row["security_id"], utc(row["execution_at"])))
    members = index(evidence["members"], lambda row: row["security_id"])
    decisions = {utc(period["open_at"]): period["target"]["target"]["decision_at"] for period in packet["periods"]}
    usage = defaultdict(lambda: engine.ZERO)
    for event in events:
        for fill in event.get("fills", []):
            name, at, side = fill["security_id"], event["as_of"], fill["side"]
            execution = utc(at)
            cutoff = decisions[execution] if event["kind"] == "rebalance" else at
            quote = quotes.get((name, execution))
            require(quote is not None and name in members, "ETF_FILL_QUOTE_MISSING")
            member_at(members[name], at, evidence["source_versions"]["membership"])
            known(quote, cutoff, evidence["source_versions"]["quotes"], "ETF_QUOTE_NOT_RECEIVED")
            require(quote["currency"] == "USD" and quote["unit"] == "one_fund_share" and quote["raw_share_factor"] == "1"
                    and quote["venue"] in provenance["approved_venues"], "ETF_QUOTE_ROUTE_OR_UNIT_NOT_APPROVED")
            require(execution < utc(quote["expires_at"]), "ETF_QUOTE_EXPIRED")
            require((quote["withdrawn_at"] is None) == (quote["withdrawal_received_at"] is None),
                    "ETF_QUOTE_WITHDRAWAL_CLOCK_INVALID")
            if quote["withdrawn_at"] is not None:
                cancelled, received = utc(quote["withdrawn_at"]), utc(quote["withdrawal_received_at"])
                require(utc(quote["observed_at"]) <= cancelled <= received, "ETF_QUOTE_WITHDRAWAL_CLOCK_INVALID")
                require(execution < cancelled, "ETF_QUOTE_WITHDRAWN")
            bid, ask = (engine.decimal(quote[field]) for field in ("bid", "ask"))
            bid_size, ask_size = (engine.decimal(quote[field]) for field in ("bid_shares", "ask_shares"))
            price, size = (ask, ask_size) if side == "buy" else (bid, bid_size)
            count = engine.decimal(fill["quantity"])
            usage[(name, execution, side)] += count
            require(0 < bid <= ask and bid_size > 0 and ask_size > 0
                    and engine.decimal(event["price_grid"][name]) == price
                    and engine.decimal(fill["notional"]) == engine.dollars(price * count), "ETF_FILL_PRICE_OR_AMOUNT_MISMATCH")
            require(usage[(name, execution, side)] <= size, "ETF_QUOTE_SIZE_EXCEEDED")
