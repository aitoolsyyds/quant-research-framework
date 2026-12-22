"""Review a sealed, point-in-time XNAS ordinary-share case in 01."""
import csv
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys


POLICY_ID = "US_XNAS_COMMON_REVIEW_V1"
POLICY = Path(__file__).with_name("current_common_stock_policy.json")
POLICY_SHA = "cd1bc71b36157ac132bcd5bf8288c164a37e5d46df65738ab7e0ba462835a7c9"
POLICY_V2_ID = "US_XNAS_COMMON_REVIEW_V2"
POLICY_VERSIONS = {
    POLICY_ID: (POLICY, POLICY_SHA, 1),
    POLICY_V2_ID: (POLICY.with_name("current_common_stock_policy_v2.json"),
                   "7ee52ed322e2e3169a08f06c1c48b15aa14a0053c9e47d550ce8c6469b10fb63", 2),
}
REASONS = (
    "CURRENT_BUSINESS_POLICY_APPROVAL_NOT_ESTABLISHED",
    "ACCOUNT_STRATEGY_ANALYSIS_AUTHORIZATION_NOT_ESTABLISHED",
    "STRATEGY_BUY_LIMIT_NOT_ESTABLISHED",
    "NO_POINT_IN_TIME_EXECUTABLE_QUOTE",
    "FIRM_UNADJUSTED_ASK_NOT_ESTABLISHED",
    "ASK_SIZE_AND_VENUE_NOT_ESTABLISHED",
    "EXECUTABLE_QUOTE_EVENT_AVAILABILITY_VALIDITY_NOT_ESTABLISHED",
    "EXECUTABLE_QUOTE_PROJECT_INTAKE_NOT_ESTABLISHED",
    "EXECUTABLE_QUOTE_PERMISSION_NOT_ESTABLISHED",
    "FORMAL_01_DECISION_RECEIPT_NOT_ESTABLISHED",
)


def checked_path(project, ref, require):
    source = (project/ref["path"]).resolve()
    require(source.is_relative_to(project), "CURRENT_01_EVIDENCE_PATH_OUTSIDE_PROJECT")
    with source.open("rb") as stream:
        require(file_digest(stream, "sha256").hexdigest() == ref["sha256"],
                "CURRENT_01_EVIDENCE_HASH_MISMATCH")
    return source


def bound_json(project, ref, require):
    return json.loads(checked_path(project, ref, require).read_bytes())


def validate_identity(project, policy, snapshot, case, require):
    public = bound_json(project, policy["public_receipt"], require)[case["symbol"]]
    require((public["security_id"], public["issuer_cik"], public["cusip"], public["listing_mic"])
            == (case["permanent_security_id"], case["issuer_cik"], case["cusip"], policy["listing_mic"])
            and public.get("nasdaq_first_session") == case["first_recorded_exchange_session"],
            "CURRENT_01_PUBLIC_IDENTITY_BINDING_MISMATCH")
    master = checked_path(project, policy["security_master"], require)
    with master.open(newline="", encoding="utf-8") as stream:
        rows = [row for row in csv.DictReader(stream) if row["security_id"] == case["permanent_security_id"]]
    require(len(rows) == 1 and rows[0]["ticker"] == case["symbol"]
            and rows[0]["current_company_cik_candidate"] == case["issuer_cik"]
            and case["cusip"] in rows[0]["cusips"].split()
            and snapshot["instrument_id"] == f"SEC-CIK:{case['issuer_cik']}:COMMON",
            "CURRENT_01_PERMANENT_IDENTITY_MISMATCH")


def read_reference_close(project, policy, case, snapshot, close_state, require, utc):
    portal = project/"05_数据与运行支撑/Investment_OS_2.0"
    if str(portal) not in sys.path:
        sys.path.insert(0, str(portal))
    from domains.data_support import close_batches

    cutoff = snapshot["as_of"]
    close_batches.query_time(cutoff)
    working = close_state.resolve()
    require(working.is_relative_to(project) and not close_state.is_symlink(),
            "CURRENT_01_CLOSE_STATE_REQUIRED")
    # The accepted observation can be read in the actual registry or in an exact copy.
    # Reject copies with changed registration times even if their SQLite payload hashes were recomputed.
    if policy["version"] == 2:
        require(working == portal/"local/data_support", "CURRENT_01_ROLLOVER_REQUIRES_CANONICAL_05")
    if working != portal/"local/data_support":
        copied = {**policy["native_05_control_copy"], "path": str(working/"quote_batches.sqlite3")}
        checked_path(project, copied, require)
    day = policy["mark_session"]
    latest = max((s["date"] for s in snapshot["sessions"] if utc(s["close_at"]) <= utc(cutoff)),
                 default=None)
    if latest != day:
        return None
    try:
        receipt = close_batches.read(close_state, cutoff, False, day=day)
    except ValueError as error:
        if str(error) == "CLOSE_BATCH_NOT_VISIBLE":
            return None
        raise
    rows = [row for row in receipt["revisions"] if row["security_id"] == case["permanent_security_id"]]
    require(receipt["marks_only"] is True and receipt["storage_profile"] == "licensed_local_observation"
            and len(rows) == 1 and rows[0] == case["mark_binding"], "CURRENT_01_CLOSE_RECEIPT_BINDING_MISMATCH")
    mark = rows[0]
    if policy["version"] == 1:
        original = bound_json(project, policy["native_05_first_batch"], require)
        registered = original["durable_registered_at"]
        source_received = original["session_proofs"][day]["source_received_at"]
    else:
        original = bound_json(project, policy["native_05_rollover_batch"], require)
        batch = close_batches.read(close_state, cutoff, False, batch=mark["batch_id"])
        proof = batch["proof"]
        require(original["after"] == batch and original["compare"]["native_inspect"] == proof
                and close_batches.timestamp(original["registered_at"]) == batch["registered_at"]
                and proof["scope"] == close_batches.ACTUAL and proof["license_sha256"] == close_batches.LICENSE_SHA
                and proof["valuation_basis"] == policy["marks_basis"] and proof["currency"] == "USD"
                and receipt["authorized_03_run_id"] is None and receipt["operational_04_publication"] is None,
                "CURRENT_01_ROLLOVER_05_SOURCE_BINDING_MISMATCH")
        registered = batch["registered_at"]
        source_received = proof["source_received_at"]
    require(registered == mark["registered_at"] and source_received == mark["first_source_received_at"]
            and utc(source_received) <= utc(registered) <= utc(cutoff),
            "CURRENT_01_CLOSE_RECEIPT_CLOCK_MISMATCH")
    return {"status": "licensed_daily_mark_observed", "use": "valuation_reference_only",
            "basis": policy["marks_basis"], "session_date": day, "batch_id": mark["batch_id"],
            "security_id": mark["security_id"], "revision": mark["revision"],
            "actual_source_received_at": mark["first_source_received_at"],
            "project_05_registered_at": mark["registered_at"], "mark_sha256": mark["mark_sha256"]}


def assess(snapshot, path, policy_id, close_state, *, project, publish, require, utc, ny):
    require(policy_id in POLICY_VERSIONS, "CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    policy_path, policy_sha, version = POLICY_VERSIONS[policy_id]
    raw = policy_path.read_bytes()
    require(sha256(raw).hexdigest() == policy_sha, "CURRENT_01_POLICY_HASH_MISMATCH")
    policy = json.loads(raw)
    require(policy_id == policy["id"] and policy["version"] == version and path in policy["paths"]
            and policy["approval"] is None and policy["live_effective_at"] is None,
            "CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    if version == 2:
        require(policy["parent_policy"] == {"id": POLICY_ID, "sha256": POLICY_SHA},
                "CURRENT_01_POLICY_PARENT_BINDING_MISMATCH")
    require(snapshot["usage"] == "replay" and close_state is not None, "CURRENT_01_REPLAY_RECEIPTS_REQUIRED")
    case = policy["known_cases"].get(snapshot["instrument_id"])
    require(case is not None, "CURRENT_01_POLICY_SECURITY_NOT_BOUND")
    packet = bound_json(project, case["packet"], require)
    expected = publish(packet, packet["input_sha256"], snapshot["as_of"], "replay")
    require(snapshot == expected, "CURRENT_01_05_REPLAY_BINDING_MISMATCH")
    validate_identity(project, policy, snapshot, case, require)
    mark = read_reference_close(project, policy, case, snapshot, close_state, require, utc)
    listing = snapshot["evidence"].get("LISTING")
    notice = snapshot["evidence"].get("RECENT_OFFICIAL_ISSUER_EVENT")
    local_date = utc(snapshot["as_of"]).astimezone(ny).date().isoformat()
    eligible = False
    if listing is not None:
        body = listing["data"]["payload"]
        require((body["symbol"], body["issuer_cik"], body["exchange_mic"], body["asset_class"])
                == (case["symbol"], case["issuer_cik"], policy["listing_mic"], policy["asset_class"]),
                "CURRENT_01_LISTING_IDENTITY_CONFLICT")
        eligible = (body["eligibility_case_from"] <= local_date <= body["eligibility_case_through"]
                    and (case["first_recorded_exchange_session"] is None
                         or case["first_recorded_exchange_session"] <= local_date))
    observed = {"source_url": notice["data"]["source"]["url"],
                "local_observation_at": notice["data"]["ingested_at"],
                "first_publication_at": notice["data"]["published_at"],
                "facts": notice["data"]["payload"]} if notice is not None else None
    missing = []
    if not eligible:
        missing.append("CURRENT_XNAS_LISTING_EVIDENCE_NOT_AVAILABLE")
    if observed is None:
        missing.append("ISSUER_EVENT_NOT_LOCALLY_AVAILABLE")
    if mark is None:
        missing.append("LICENSED_05_DAILY_MARK_NOT_AVAILABLE")
    missing.append("CURRENT_VALUATION_BASELINE_NOT_ESTABLISHED" if path == "value"
                   else "VERIFIED_PRE_EVENT_EXPECTATION_NOT_ESTABLISHED")
    return {
        "issuer_cik": case["issuer_cik"] if eligible else None,
        "symbol": case["symbol"] if eligible or mark is not None else None,
        "permanent_security_id": case["permanent_security_id"] if eligible or mark is not None else None,
        "cusip": case["cusip"] if eligible else None,
        "exchange_mic": policy["listing_mic"] if eligible else None, "eligible_case": eligible,
        "decision": "insufficient_evidence", "reason_codes": missing + list(REASONS),
        "case_buy_price_cap": None, "buy_price_cap": None, "currency": "USD",
        "valid_until": None, "case_next_session_open": None,
        "supporting_evidence": [item for item, has in (
            ("same_security_xnas_ordinary_share", eligible),
            ("official_issuer_event_observed", observed is not None),
            ("licensed_daily_close_reference", mark is not None)) if has],
        "counter_evidence": ["unverified_business_policy_and_execution_inputs"],
        "reported_close": None, "close_reference": mark, "issuer_observation": observed,
        "eligibility_scope": "case_listing_only",
        "listing_observed_at": listing["data"]["ingested_at"] if eligible else None,
        "listing_evidence_revision": listing["data"]["revision"] if eligible else None,
        "listing_case_window": {
            "from": body["eligibility_case_from"], "through": body["eligibility_case_through"],
        } if eligible else None,
        "policy_version": policy["version"], "policy_sha256": policy_sha,
        "policy_profile": policy["profile"], "policy_approval": None, "policy_live_effective_at": None,
        "firm_ask": None, "ask_size_shares": None, "quote_project_received_at": None,
        "account_strategy_authorization": None, "formal_decision_received_at": None,
        "analysis_target": None, "order": None,
    }
