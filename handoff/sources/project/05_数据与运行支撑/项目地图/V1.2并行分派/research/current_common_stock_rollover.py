"""Add one approved-source valuation release to the read-only 01 stock review."""

from pathlib import Path
import sys

import current_common_stock as v1


POLICY_ID = "US_XNAS_COMMON_REVIEW_V2"
POLICY_FILE = Path(__file__).with_name("current_common_stock_policy_v2.json")
POLICY_SHA = "7ee52ed322e2e3169a08f06c1c48b15aa14a0053c9e47d550ce8c6469b10fb63"


def reference_close(portal, state, policy, case, cutoff, require, utc):
    if str(portal) not in sys.path:
        sys.path.insert(0, str(portal))
    from domains.data_support import close_batches

    day = policy["mark_session"]
    try:
        receipt = close_batches.read(state, cutoff, False, day=day)
    except ValueError as error:
        if str(error) == "CLOSE_BATCH_NOT_VISIBLE":
            return None
        raise
    rows = [row for row in receipt["revisions"] if row["security_id"] == case["permanent_security_id"]]
    require(receipt["marks_only"] is True and receipt["storage_profile"] == "licensed_local_observation"
            and receipt["authorized_03_run_id"] is None and receipt["operational_04_publication"] is None
            and rows == [case["mark_binding"]], "CURRENT_01_CLOSE_RECEIPT_BINDING_MISMATCH")
    mark = rows[0]
    original = v1.bound_json(close_batches.PROJECT, policy["native_05_rollover_batch"], require)
    batch = close_batches.read(state, cutoff, False, batch=mark["batch_id"])
    proof = batch["proof"]
    require(original["after"] == batch and original["compare"]["native_inspect"] == proof
            and close_batches.timestamp(original["registered_at"]) == batch["registered_at"]
            and proof["scope"] == close_batches.ACTUAL and proof["license_sha256"] == close_batches.LICENSE_SHA
            and proof["valuation_basis"] == policy["marks_basis"] and proof["currency"] == "USD",
            "CURRENT_01_ROLLOVER_05_SOURCE_BINDING_MISMATCH")
    registered = batch["registered_at"]
    received = proof["source_received_at"]
    require(registered == mark["registered_at"] and received == mark["first_source_received_at"]
            and utc(received) <= utc(registered) <= utc(cutoff), "CURRENT_01_CLOSE_RECEIPT_CLOCK_MISMATCH")
    return {"status": "licensed_daily_mark_observed", "use": "valuation_reference_only",
            "basis": policy["marks_basis"], "session_date": day, "batch_id": mark["batch_id"],
            "security_id": mark["security_id"], "revision": mark["revision"],
            "actual_source_received_at": received, "project_05_registered_at": registered,
            "mark_sha256": mark["mark_sha256"]}


def assess(snapshot, path, policy_id, close_state, *, project, publish, require, utc, ny):
    policy = v1.bound_json(project, {"path": str(POLICY_FILE), "sha256": POLICY_SHA}, require)
    require(policy_id == policy["id"] == POLICY_ID and policy["version"] == 2 and path in policy["paths"]
            and policy["approval"] is None and policy["live_effective_at"] is None
            and policy["parent_policy"] == {"id": v1.POLICY_ID, "sha256": v1.POLICY_SHA},
            "CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    require(snapshot["usage"] == "replay" and close_state is not None, "CURRENT_01_REPLAY_RECEIPTS_REQUIRED")
    portal = project / "05_数据与运行支撑/Investment_OS_2.0"
    require(close_state.resolve() == portal/"local/data_support" and not close_state.is_symlink(),
            "CURRENT_01_ROLLOVER_REQUIRES_CANONICAL_05")
    card = v1.assess(snapshot, path, v1.POLICY_ID, close_state, project=project, publish=publish,
                     require=require, utc=utc, ny=ny)
    cutoff = snapshot["as_of"]
    latest = max((session["date"] for session in snapshot["sessions"] if utc(session["close_at"]) <= utc(cutoff)),
                 default="")
    require(latest >= policy["mark_session"] and card["close_reference"] is None,
            "CURRENT_01_ROLLOVER_SESSION_NOT_REACHED")
    case = policy["known_cases"][snapshot["instrument_id"]]
    card.update(policy_version=policy["version"], policy_sha256=POLICY_SHA)
    if latest == policy["mark_session"]:
        mark = reference_close(portal, close_state, policy, case, cutoff, require, utc)
        if mark is not None:
            card.update(close_reference=mark, symbol=case["symbol"], permanent_security_id=case["permanent_security_id"])
            card["reason_codes"].remove("LICENSED_05_DAILY_MARK_NOT_AVAILABLE")
            card["supporting_evidence"].append("licensed_daily_close_reference")
    return card
