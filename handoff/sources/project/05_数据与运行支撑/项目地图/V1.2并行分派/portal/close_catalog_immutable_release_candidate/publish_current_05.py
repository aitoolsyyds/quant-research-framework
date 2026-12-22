"""Preview the exact Dec 8 licensed batch and publish its catalog only on controller confirmation."""
from argparse import ArgumentParser
import csv
from datetime import timedelta
from io import StringIO
import json
import os
from pathlib import Path
import re
import signal
import stat
import sys
from time import sleep

sys.path.insert(0, str(Path(__file__).resolve().parent))
from install import LICENSED, PREPARER, checked, fsync_dir, install_catalog, proposal, regular, sibling_bytes, validated
from verify import HERE, MODULE, OS, PORTAL, SOURCE, cli, code_pair, digest, now, put, ref, require

sys.path.insert(0, str(OS))
from domains.data_support import close_batches
from domains.user_config import managed_close
from performance import instant

CAPTURE = PORTAL / "dec08_licensed_close_capture"
ATTEMPT = CAPTURE / "attempt-001"
FOLLOW = CAPTURE / "prepare-001/RESULT.json"
APPROVAL = FOLLOW.with_name("CONTROLLER_PUBLISH_APPROVAL.json")
DAY = "2026-12-08"
EXPECTED = {("MSFT", DAY), ("WMT", DAY)}
EXPECTED_ID = {"SHARADAR:198508", "SHARADAR:199233"}
WAITING = {"WAIT_MARKET_CLOSE", "WAIT_ORIGINAL_CAPTURE_PROPOSAL"}
HEX = re.compile(r"[a-f0-9]{64}")
CHAT_ID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")


def read(path):
    return json.loads(path.read_bytes())


def original_file(path, directory):
    require(path == path.resolve() and path.parent == directory and path.is_file() and not path.is_symlink()
            and path.stat().st_nlink == 1, "PUBLISH_EXPECTED_EXACT_ORIGINAL_FILE")
    return path


def validate_clock(capture, start, checked_at, at, official_close):
    sent, received = map(instant, (capture["request_started_at"], capture["response_received_at"]))
    require(start["session"] == DAY and instant(start["official_close_at"]) == official_close
            and official_close <= instant(start["not_before"]) <= sent <= received <= instant(checked_at) <= at
            and sent < instant(start["deadline"]), "PUBLISH_ACTUAL_CAPTURE_TIME_OUTSIDE_WINDOW")
    return sent, received


def native_candidate(data, cutoff):
    return cli(Path(data["new_module"]["path"]), "inspect", data["added"][0], cutoff)


def validate_actual_follow(cutoff, recovery=None):
    at = instant(cutoff)
    start_path = original_file(ATTEMPT / "START.json", ATTEMPT)
    start = read(start_path)
    closes = managed_close.sessions(managed_close.registry()["calendar"], include_previous=True)
    official_close = instant(closes[DAY])
    if at < official_close:
        return {"status": "WAIT_MARKET_CLOSE", "scheduled_close": closes[DAY], "capture_not_before": start["not_before"]}
    if not FOLLOW.is_file():
        return {"status": "WAIT_ORIGINAL_CAPTURE_PROPOSAL", "scheduled_close": closes[DAY],
                "capture_not_before": start["not_before"], "capture_deadline": start["deadline"]}
    follower_path = original_file(FOLLOW, FOLLOW.parent)
    follower = read(follower_path)
    require(follower["status"] == "ACTUAL_LICENSED_CAPTURE_AND_ORIGINAL_05_PROPOSAL_VERIFIED"
            and follower["registered"] is False, "PUBLISH_ORIGINAL_FOLLOW_RESULT_NOT_VERIFIED")
    proposed_path, _ = checked(follower["original_proposal_result"])
    require(proposed_path.parent.parent == PREPARER and proposed_path.name == "RESULT.json",
            "PUBLISH_UNBOUND_ORIGINAL_PROPOSAL_RESULT")
    prepared = proposal(proposed_path)
    require(prepared["scope"] == close_batches.ACTUAL and prepared["added"] == [follower["batch_id"]],
            "PUBLISH_ONLY_REAL_ONE_BATCH")
    if recovery:
        _, module, catalog, preserved, added, authority = recovery_pair(SOURCE, prepared, recovery)
    else:
        _, _, module, catalog, preserved, added, authority = validated(SOURCE, prepared, False)
    require(added == [follower["batch_id"]], "PUBLISH_BATCH_DIFFERS_FROM_ORIGINAL_FOLLOW")
    spec = authority["batches"][added[0]]
    receipt_path = original_file(ATTEMPT / "RECEIPT.json", ATTEMPT)
    payload_path = original_file(ATTEMPT / "licensed_prices_private.csv", ATTEMPT)
    grant_path = original_file(ATTEMPT / "PROPOSED_GRANT.json", ATTEMPT)
    receipt_ref, payload_ref = ref(receipt_path), ref(payload_path)
    require(spec["receipt"] == receipt_ref and spec["payload"] == payload_ref
            and read(grant_path) == {"batches": {added[0]: spec}}
            and spec["scope"] == close_batches.ACTUAL and spec["dates"] == [DAY]
            and spec["tickers"] == ["MSFT", "WMT"] and spec["corrections"] == {}
            and spec["calendar_version"] == start["calendar_version"], "PUBLISH_ORIGINAL_CAPTURE_PIN_OR_SCOPE_MISMATCH")
    receipt = read(receipt_path)
    query = receipt["parameters_without_credential"]
    require(receipt["mode"] == "already_licensed_read_only_receipt_probe" and receipt["provider"] == "Sharadar"
            and receipt["endpoint_without_parameters"] == "https://api.sharadar.com/v1.0/data/stocks"
            and query["from"] == query["to"] == DAY and query["ticker"] == "MSFT,WMT"
            and str(query["limit"]) == "2" and query["fields"].split(",") == close_batches.FIELDS
            and receipt["entitlement_reference"] == str(close_batches.LICENSE)
            and start["license"] == ref(close_batches.LICENSE)
            and receipt["status"] == "RECEIVED_FULL_PROBE" and receipt["http_status"] == 200
            and receipt["http_requests"] == 1 and receipt["expected_rows"] == receipt["rows_received"] == 2
            and not receipt["missing_instruments_with_dates"]
            and set(map(tuple, receipt["present_instruments_with_dates"])) == EXPECTED,
            "PUBLISH_ACTUAL_LICENSED_TWO_ROW_RECEIPT_REQUIRED")
    require(receipt["response_sha256"] == payload_ref["sha256"] and receipt["response_byte_count"] == payload_ref["bytes"],
            "PUBLISH_CAPTURE_RESPONSE_SHA_MISMATCH")
    reader = csv.DictReader(StringIO(payload_path.read_text(), newline=""))
    rows = list(reader)
    require(reader.fieldnames == close_batches.FIELDS and len(rows) == 2
            and {(row["ticker"], row["date"]) for row in rows} == EXPECTED, "PUBLISH_ACTUAL_CAPTURE_ROWS_MISMATCH")
    _, received = validate_clock(receipt, start, follower["at_utc"], at, official_close)
    inspected = native_candidate(prepared, cutoff)
    proof = prepared["new_proof"]
    require(inspected == {"exit": 0, "body": proof} and proof["scope"] == close_batches.ACTUAL
            and proof["source_receipt_sha256"] == receipt_ref["sha256"]
            and proof["response_sha256"] == payload_ref["sha256"]
            and instant(proof["source_received_at"]) == received and len(proof["rows"]) == 2
            and {(row["symbol"], row["session_date"]) for row in proof["rows"]} == EXPECTED
            and {row["security_id"] for row in proof["rows"]} == EXPECTED_ID, "PUBLISH_NATIVE_PROOF_DRIFT")
    bindings = {
        "session": DAY, "batch_id": added[0], "follower_sha256": ref(follower_path)["sha256"],
        "original_proposal_result_sha256": ref(proposed_path)["sha256"],
        "actual_capture_receipt_sha256": receipt_ref["sha256"], "actual_capture_payload_sha256": payload_ref["sha256"],
        "old_code_sha256": prepared["old_module"]["sha256"], "old_catalog_sha256": prepared["old_catalog"]["sha256"],
        "candidate_code_sha256": ref(module)["sha256"], "candidate_catalog_sha256": ref(catalog)["sha256"],
    }
    return {"status": "PREVIEW_READY_CONTROLLER_CONFIRMATION_REQUIRED", "actual_capture_received_at": received.isoformat(),
            "follow_verified_at": follower["at_utc"], "publish_bindings": bindings,
            "preparation": prepared, "preserved_batches": preserved}


def confirmation(data, authorization, expected_sha, controller_chat, at):
    require(authorization.is_file() and not authorization.is_symlink()
            and authorization == authorization.resolve() and authorization.stat().st_nlink == 1,
            "PUBLISH_CONTROLLER_APPROVAL_FILE_REQUIRED")
    require(expected_sha is not None and HEX.fullmatch(expected_sha), "PUBLISH_EXPLICIT_APPROVAL_SHA_REQUIRED")
    raw = authorization.read_bytes()
    require(digest(raw) == expected_sha, "PUBLISH_CONTROLLER_APPROVAL_SHA_MISMATCH")
    record = json.loads(raw)
    require(record["schema"] == "05.current_close.catalog_publish_authorization.v1"
            and record["decision"] == "APPROVE_05_CATALOG_ONLY" and record["publish_bindings"] == data["publish_bindings"]
            and record["registration_authorized_by_this_record"] is False
            and record["service_restart_authorized_by_this_record"] is False
            and controller_chat is not None and CHAT_ID.fullmatch(controller_chat)
            and record["controller_chat_id"] == controller_chat
            and bool(record["controller_native_evidence_ref"]), "PUBLISH_WRONG_CONTROLLER_OR_APPROVAL_SCOPE")
    accepted = instant(record["approved_at"])
    require(instant(data["follow_verified_at"]) <= accepted <= at, "PUBLISH_CONTROLLER_APPROVAL_TIME_INVALID")
    return ref(authorization)


def switch_pair(target, prepared, audit, cutoff, *, allow_private_control=False, verify_unchanged=None,
                authorization=None, stop_after_switch=False):
    """Shared core. Production authorization is checked before calling this function."""
    require(target == SOURCE or (target.is_relative_to(HERE) and target != HERE), "PUBLISH_WRONG_TARGET_SCOPE")
    require(target != SOURCE or (not allow_private_control and not stop_after_switch
                                 and verify_unchanged is not None and authorization is not None),
            "PUBLISH_CANONICAL_REQUIRES_RECHECKED_CONTROLLER_AUTHORIZATION")
    require(audit.is_relative_to(HERE) and audit != HERE, "PUBLISH_AUDIT_OUTSIDE_CANDIDATE")
    old, old_catalog, module, catalog, preserved, added, merged = validated(target, prepared, allow_private_control)
    if not allow_private_control:
        require(len(added) == 1 and all(merged["batches"][key]["scope"] == LICENSED for key in added),
                "PUBLISH_ONLY_REAL_ONE_BATCH")
    old_ref, old_catalog_ref = ref(old), ref(old_catalog)
    module_ref, catalog_ref = ref(module), ref(catalog)
    before = {key: cli(old, "inspect", key, cutoff) for key in preserved}
    require(all(value["exit"] == 0 for value in before.values()), "PUBLISH_ORIGINAL_BATCH_UNREADABLE")
    candidate_old = {key: cli(module, "inspect", key, cutoff) for key in preserved}
    candidate_new = {key: cli(module, "inspect", key, cutoff, control=merged["batches"][key]["scope"] != LICENSED)
                     for key in added}
    require(before == candidate_old and all(value["exit"] == 0 for value in candidate_new.values()),
            "PUBLISH_ORIGINAL_CANDIDATE_REPLAY_FAILED")
    if "old_proofs" in prepared:
        require({key: value["body"] for key, value in before.items()} == prepared["old_proofs"]
                and [value["body"] for value in candidate_new.values()] == [prepared["new_proof"]],
                "PUBLISH_PREPARER_PROOF_DRIFT")
    audit.mkdir(exist_ok=False)
    catalog_target = target / catalog.name
    install_catalog(catalog_target, catalog.read_bytes(), stat.S_IMODE(old_catalog.stat().st_mode))
    previous_module = audit / "PREVIOUS_MODULE.py"
    with previous_module.open("xb") as backup:
        backup.write(old.read_bytes())
        backup.flush()
        os.fsync(backup.fileno())
    pending = {"schema": "05.catalog_publish_pre_switch.v1", "at": now(), "native_precheck_at": cutoff,
               "target": str(target), "old_code": old_ref, "old_catalog": old_catalog_ref,
               "old_module_snapshot": ref(previous_module), "candidate_code": module_ref,
               "new_registry": ref(catalog_target), "inspected_old": before, "inspected_new": candidate_new,
               "controller_authorization": authorization, "registered": False, "restarted": False}
    with (audit / "PRE_SWITCH.json").open("x") as checkpoint:
        json.dump(pending, checkpoint, indent=2, ensure_ascii=False)
        checkpoint.write("\n")
        checkpoint.flush()
        os.fsync(checkpoint.fileno())
    fsync_dir(audit)
    if verify_unchanged is not None:
        verify_unchanged()
    require(ref(old) == old_ref and ref(old_catalog) == old_catalog_ref and ref(module) == module_ref
            and ref(catalog) == catalog_ref and ref(catalog_target)["sha256"] == catalog_ref["sha256"],
            "PUBLISH_PAIR_CHANGED_BEFORE_ATOMIC_SWITCH")
    with sibling_bytes(old, module.read_bytes(), stat.S_IMODE(old.stat().st_mode)) as source:
        os.replace(source, old)
    fsync_dir(target)
    if stop_after_switch:
        os.kill(os.getpid(), signal.SIGSTOP)
    return complete_readback(target, prepared, audit, authorization, recovered=False)


def recovery_pair(target, prepared, audit):
    pending_path = regular(audit / "PRE_SWITCH.json")
    pending = read(pending_path)
    require(pending["schema"] == "05.catalog_publish_pre_switch.v1" and pending["target"] == str(target)
            and pending["registered"] is False and pending["restarted"] is False,
            "PUBLISH_RECOVERY_PRE_SWITCH_SCOPE_INVALID")
    module, module_bytes = checked(prepared["new_module"])
    catalog, catalog_bytes = checked(prepared["new_catalog"])
    active_module = regular(target / MODULE.name)
    require(active_module.read_bytes() == module_bytes, "PUBLISH_RECOVERY_APPROVED_MODULE_NOT_INSTALLED")
    active_catalog = regular(target / catalog.name)
    old_catalog = regular(target / Path(prepared["old_catalog"]["path"]).name)
    snapshot = regular(audit / "PREVIOUS_MODULE.py")
    old_bytes = snapshot.read_bytes()
    require(ref(snapshot) == pending["old_module_snapshot"]
            and digest(old_bytes) == prepared["old_module"]["sha256"] == pending["old_code"]["sha256"]
            and ref(old_catalog) == pending["old_catalog"]
            and digest(old_catalog.read_bytes()) == prepared["old_catalog"]["sha256"]
            and catalog.name == f"close_batch_authority.{digest(catalog_bytes)}.json"
            and active_catalog.read_bytes() == catalog_bytes and ref(active_catalog) == pending["new_registry"]
            and ref(module) == pending["candidate_code"]
            and module_bytes == code_pair(old_bytes.decode(), catalog.name, digest(catalog_bytes)).encode(),
            "PUBLISH_RECOVERY_PAIR_OR_PRIOR_PIN_CHANGED")
    old, new = read(old_catalog), json.loads(catalog_bytes)
    prior = set(old["batches"])
    added = new["batches"].keys() - prior
    require(added == set(prepared["added"]) == pending["inspected_new"].keys()
            and prior == pending["inspected_old"].keys() and prior <= new["batches"].keys()
            and all(old["batches"][key] == new["batches"][key] for key in prior)
            and {key: value for key, value in old.items() if key != "batches"}
                == {key: value for key, value in new.items() if key != "batches"}
            and (target != SOURCE or (len(added) == 1 and all(new["batches"][key]["scope"] == LICENSED for key in added))),
            "PUBLISH_RECOVERY_AUTHORITY_NOT_EXACT_APPEND")
    return pending, module, catalog, sorted(prior), sorted(added), new


def complete_readback(target, prepared, audit, authorization, *, recovered):
    pending, _, catalog, preserved, added, merged = recovery_pair(target, prepared, audit)
    require(pending["controller_authorization"] == authorization
            and (target != SOURCE or authorization is not None), "PUBLISH_RECOVERY_CONTROLLER_BINDING_DIFFERS")
    active_module = target / MODULE.name
    cutoff = pending["native_precheck_at"]
    fresh_old = {key: cli(active_module, "inspect", key, cutoff) for key in preserved}
    fresh_new = {key: cli(active_module, "inspect", key, cutoff, control=merged["batches"][key]["scope"] != LICENSED)
                 for key in added}
    require(fresh_old == pending["inspected_old"] and fresh_new == pending["inspected_new"]
            and all(value["exit"] == 0 for value in (*fresh_old.values(), *fresh_new.values())),
            "PUBLISH_POST_SWITCH_NATIVE_READBACK_FAILED")
    if "old_proofs" in prepared:
        require({key: value["body"] for key, value in fresh_old.items()} == prepared["old_proofs"]
                and [value["body"] for value in fresh_new.values()] == [prepared["new_proof"]],
                "PUBLISH_RECOVERY_PREPARER_PROOF_DRIFT")
    result = {
        "status": "CATALOG_MODULE_ONLY_PUBLISHED_AND_NATIVE_READ_BACK", "canonical": target == SOURCE,
        "module": ref(active_module), "new_catalog": ref(target / catalog.name),
        "old_catalog": pending["old_catalog"], "preserved_batches": preserved, "added_batches": added,
        "actual_new_source_proof": fresh_new, "controller_authorization": authorization,
        "registered": False, "restarted": False,
    }
    destination = audit / "RESULT.json"
    if destination.exists():
        existing = read(regular(destination))
        require(all(existing[key] == value for key, value in result.items()), "PUBLISH_RECOVERY_RESULT_DIFFERS")
        return existing
    result.update(at=now(), post_switch_recovered=recovered, module_switch_repeated=False)
    with sibling_bytes(destination, (json.dumps(result, indent=2, ensure_ascii=False) + "\n").encode(), 0o600) as staged:
        os.replace(staged, destination)
    fsync_dir(audit)
    return result


def run(args):
    recovery = None
    if args.operation == "publish":
        require(not args.wait and args.audit is not None and args.controller_chat is not None
                and CHAT_ID.fullmatch(args.controller_chat) and args.approval_sha256 is not None
                and HEX.fullmatch(args.approval_sha256), "PUBLISH_EXPLICIT_CONTROLLER_ACTION_WITH_AUDIT_REQUIRED")
        if (args.audit.resolve() / "PRE_SWITCH.json").is_file():
            recovery = args.audit.resolve()
            require(recovery.is_relative_to(HERE) and recovery != HERE, "PUBLISH_AUDIT_OUTSIDE_CANDIDATE")
    while True:
        cutoff = now()
        data = validate_actual_follow(cutoff, recovery)
        if data["status"] not in WAITING or not args.wait:
            break
        end = instant(read(ATTEMPT / "START.json")["deadline"]) + timedelta(seconds=40)
        if instant(cutoff) >= end:
            break
        sleep(min(15, (end - instant(cutoff)).total_seconds()))
    if data["status"] in WAITING:
        print(json.dumps(data))
        return 75
    if args.operation in ("status", "preview"):
        print(json.dumps({k: v for k, v in data.items() if k != "preparation"}, ensure_ascii=False))
        return 0
    authorization = confirmation(data, APPROVAL, args.approval_sha256, args.controller_chat, instant(cutoff))
    if recovery:
        result = complete_readback(SOURCE, data["preparation"], recovery, authorization, recovered=True)
        print(json.dumps(result, ensure_ascii=False))
        return 0

    def verify_unchanged():
        require(validate_actual_follow(now())["publish_bindings"] == data["publish_bindings"]
                and ref(APPROVAL) == authorization, "PUBLISH_APPROVED_ORIGINAL_SOURCE_CHANGED")

    result = switch_pair(SOURCE, data["preparation"], args.audit.resolve(), cutoff,
                         verify_unchanged=verify_unchanged, authorization=authorization)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("status", "preview", "publish"), default="status", nargs="?")
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--controller-chat")
    parser.add_argument("--approval-sha256")
    parser.add_argument("--audit", type=Path)
    try:
        raise SystemExit(run(parser.parse_args()))
    except (ValueError, OSError, KeyError, TypeError) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2) from error
