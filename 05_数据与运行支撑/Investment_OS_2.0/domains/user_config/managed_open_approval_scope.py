"""Bind the existing 01, 02 and 05 paper-opening authorities before run approval."""
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
DATA = next(directory for directory in HERE.parents if directory.name == "05_数据与运行支撑")
sys.path.insert(0, str(DATA / "Investment_OS_2.0"))
from domains.data_support import managed_open_market as market
from domains.opportunities import managed_open_evidence as evidence
from domains.user_config import managed_close as native, managed_open_sources as sources
from domains.user_config import managed_open_target as target, managed_opening, replay
from performance import instant, require


CANONICAL_INPUTS = managed_opening.LOCAL_STATE / "opening_execution_authorities"
PUBLIC_KEY = re.compile(r"[0-9a-fA-F]{64}")


def authority_ref(ref, scope):
    require(isinstance(ref, dict) and set(ref) == {"path", "sha256"} and native.DIGEST.fullmatch(ref["sha256"]),
            "OPEN_EXECUTION_AUTHORITY_REFERENCE_REQUIRED")
    path = replay.PROJECT / ref["path"]
    require(path.is_relative_to(replay.PROJECT) and path.relative_to(replay.PROJECT).as_posix() == ref["path"] and path.resolve() == path,
            "OPEN_EXECUTION_AUTHORITY_PATH_INVALID")
    require(scope != native.CURRENT or path.is_relative_to(CANONICAL_INPUTS),
            "OPEN_EXECUTION_CANONICAL_AUTHORITY_REQUIRED")
    return path


def bind(origin, approval, run, window, publishers_ref, evidence_ref, at):
    require(approval["policy_scope"] in {"value", "short_term"}, "OPEN_EXECUTION_NATIVE_01_PATH_UNAVAILABLE")
    scope = approval["source_scope"]
    require(publishers_ref is not None and evidence_ref is not None, "OPEN_EXECUTION_REAL_ROLE_INPUTS_REQUIRED")
    authority_ref(publishers_ref, scope)
    authority_ref(evidence_ref, scope)
    if scope == native.CURRENT:
        approved_publishers = sources.ref_document(publishers_ref, sources.CURRENT)
        authority_ref(approved_publishers["publishers"][sources.MARKET].get("license"), scope)
    row = approval | {"open_input_publishers": publishers_ref, "open_01_evidence": evidence_ref}
    _, _, publishers, license_doc = sources.publisher_authority(origin, row, run)
    reviewer = target.reviewer_for(publishers)
    one = evidence.evidence_authority(row, publishers, run)
    two, five = (publishers["publishers"][role] for role in (sources.TARGET, sources.MARKET))
    authority_ref(five["license"], scope)
    authority_ref(license_doc.get("raw_open_feed"), scope)
    feed = market.feed_authority(license_doc, publishers)
    identities = (one["producer_id"], two["producer_id"], five["producer_id"], reviewer["reviewer_id"], feed["ingestor_id"])
    keys = (one["public_key"], two["public_key"], five["public_key"], reviewer["public_key"], feed["ingestor_public_key"])
    require(all(isinstance(value, str) and value.strip() for value in identities)
            and all(isinstance(key, str) and PUBLIC_KEY.fullmatch(key) and key != "0" * 64 for key in keys),
            "OPEN_EXECUTION_PUBLIC_ROLE_IDENTITY_REQUIRED")
    require(one["strategy_id"] == approval["strategy_id"], "OPEN_EXECUTION_01_STRATEGY_CHANGED")
    open_at, closes = sources.session_times(origin, window["session_date"])
    require(window["open_at"] == open_at and window["close_at"] == closes[window["session_date"]],
            "OPEN_EXECUTION_WINDOW_NOT_NATIVE")
    decision = instant(window["decision_at"])
    require(instant(publishers["authorized_at"]) <= instant(at) < decision < instant(open_at),
            "OPEN_EXECUTION_AUTHORITY_NOT_VISIBLE_OR_LATE")
    require(instant(license_doc["valid_from"]) <= decision < instant(open_at) < instant(license_doc["valid_until"]),
            "OPEN_EXECUTION_LICENSE_DOES_NOT_COVER_OPEN")
    require(set(license_doc["securities"]) & feed["instruments"].keys(), "OPEN_EXECUTION_NO_LICENSED_FEED_INSTRUMENTS")
    if scope == native.CURRENT:
        policy = one["native_policy"]
        require(native.DIGEST.fullmatch(policy["sha256"]) and policy["id"]
                and instant(policy["live_effective_at"]) <= decision, "OPEN_EXECUTION_01_POLICY_NOT_EFFECTIVE")
    return {"01": identities[0], "02": identities[1], "05": identities[2], "02_reviewer": identities[3],
        "05_ingestor": identities[4], "05_source": license_doc["source_id"], "05_feed": feed["feed_id"],
        "05_license_valid_from": license_doc["valid_from"], "05_license_valid_until": license_doc["valid_until"],
        "05_license_sha256": five["license"]["sha256"], "01_authority_sha256": evidence_ref["sha256"],
        "publisher_authority_sha256": publishers_ref["sha256"], "window": window}
