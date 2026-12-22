"""Private, versioned issuance of a verified 03 opening application."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import ast
import fcntl
import json
from os import O_CREAT, O_NOFOLLOW, O_RDWR
import os
import stat
import sys
from tempfile import mkstemp

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
sys.path.insert(0, str(PARENT))
import cold_start as cold

native, opening, replay, sources = cold.native, cold.opening, cold.replay, cold.sources
document, instant, require, timestamp = cold.document, cold.instant, cold.require, cold.timestamp
CONTROL = opening.CONTROL_SOURCE
APP = "03.managed_opening_approval_application.v1"
POINTER = "03.private_managed_close_registry_pointer.v1"
GOLD_INSTALLER = HERE.parents[1] / "close_catalog_immutable_release_candidate/install.py"
GOLD_SHA = "58d42d614c2194c282c7df6104a2954d3b7f969291200bfa5f56fd7e9b4aec53"


def acceptance_math():
    """Reuse the sealed 05 immutable write and same-directory temporary-file primitives."""
    raw = GOLD_INSTALLER.read_bytes()
    require(GOLD_INSTALLER.resolve() == GOLD_INSTALLER and sha256(raw).hexdigest() == GOLD_SHA,
            "OPENING_ORIGINAL_IMMUTABLE_INSTALLER_CHANGED")
    names = {"regular", "fsync_dir", "sibling_bytes", "install_catalog"}
    functions = [node for node in ast.parse(raw).body if isinstance(node, ast.FunctionDef) and node.name in names]
    require({node.name for node in functions} == names, "OPENING_ORIGINAL_IMMUTABLE_INSTALLER_INCOMPLETE")
    scope = {"os": os, "mkstemp": mkstemp, "Path": Path, "contextmanager": contextmanager, "require": require}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(GOLD_INSTALLER), "exec"), scope)
    return scope


io = acceptance_math()


def private(path):
    require(path.is_absolute() and path.resolve() == path and path != HERE and path.is_relative_to(HERE) and path.is_dir(),
            "OPENING_APPROVAL_PRIVATE_ROOT_REQUIRED")
    return path


def reference(ref):
    require(set(ref) == {"path", "sha256"}, "OPENING_APPROVAL_FILE_REFERENCE_REQUIRED")
    path = replay.PROJECT / ref["path"]
    require(path.is_relative_to(HERE) and str(path.relative_to(replay.PROJECT)) == ref["path"],
            "OPENING_APPROVAL_PRIVATE_FILE_REQUIRED")
    return opening.pinned_json(path, ref["sha256"])


def record_ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": sha256(path.read_bytes()).hexdigest()}


def current(catalog, calendar):
    head = private(catalog) / "CURRENT.json"
    if not head.exists():
        return None, {"schema": opening.REGISTRY_SCHEMA, "scope": CONTROL, "calendar": calendar, "runs": {}}
    body = io["regular"](head).read_bytes()
    pointer = json.loads(body)
    require(pointer["schema"] == POINTER, "OPENING_APPROVAL_BAD_PRIVATE_HEAD")
    registry_ref = pointer["registry"]
    require(replay.PROJECT / registry_ref["path"] == catalog / f"registry.{registry_ref['sha256']}.json",
            "OPENING_APPROVAL_WRONG_IMMUTABLE_FILE")
    registry = reference(registry_ref)
    require(registry["schema"] == opening.REGISTRY_SCHEMA and registry["scope"] == CONTROL
            and registry["calendar"] == calendar, "OPENING_APPROVAL_SCOPE_OR_CALENDAR_DRIFT")
    return sha256(body).hexdigest(), registry


def validate_inputs(store, db, owner, bundle, purpose, publishers_ref, at):
    require(purpose in {"cash_opening_only", "opening_execution"}
            and (publishers_ref is None) == (purpose == "cash_opening_only"), "OPENING_APPROVAL_PUBLISHERS_REQUIRED_FOR_EXECUTION")
    intent = store.read_record(db, cold.INTENT, owner)
    settled = store.read_record(db, cold.SETTLED, owner)
    cold.check_reentry(store, db, intent, at)
    require(instant(settled["sealed_at"]) <= instant(at), "OPENING_APPROVAL_SOURCE_NOT_YET_VISIBLE")
    require(bundle["status"] == "WAIT_INDEPENDENT_APPROVAL" and bundle["scope"] == CONTROL
            and bundle["run_id"] == settled["run_id"], "OPENING_APPROVAL_WRONG_UNAPPROVED_RUN")
    plan_ref = bundle["plan"]
    plan = reference(plan_ref)
    entry = bundle["unapproved_registration_fields"]
    source_ref = entry["opening_admission"]["settlement_source"]
    source = reference(source_ref)
    cfg, events = (settled["candidate"][field] for field in ("config", "events"))
    strategy = intent.get("strategy_id", intent["strategy"])
    require(plan == {"schema": opening.PLAN_SCHEMA, "run_id": settled["run_id"],
                     "first_session": intent["first_session"], "candidate": settled["candidate"], "settlement_source": source_ref}
            and source == settled["source"] and source["scope"] == CONTROL
            and source["received_at"] == settled["sealed_at"] and source["market_as_of"] == intent["baseline_close"]
            and source["ledger_snapshot_id"] == events[-1]["ledger_id"]
            and plan["run_id"] == native.engine.hash_body(plan["candidate"]), "OPENING_APPROVAL_PLAN_SOURCE_OR_RUN_DRIFT")
    owner_key = document([replay.ACCOUNT, intent["strategy"], strategy, intent["first_session"]])[1]
    require(owner_key == owner and cfg["strategy_id"] == strategy and cfg["scope"] == native.CONTROL
            and cfg["account_id"] == replay.ACCOUNT and cfg["mode"] == replay.MODE and cfg["currency"] == "USD"
            and cfg["asset_class"] == "common_stock" and cfg["fee_bps"] == intent["request"]["fee_bps"]
            and len(events) == 2 and events[0]["kind"] == "initial_cash" and events[1]["kind"] == "settle"
            and all(event["event_upper_seq"] == seq and event["cash"] == intent["request"]["initial_cash"]
                    and event["positions"] == {} and native.engine.decimal(event["fees_to_date"]) == 0
                    and event["ledger_id"] == native.engine.hash_body({k: v for k, v in event.items() if k != "ledger_id"})
                    for seq, event in enumerate(events))
            and events[0]["previous_ledger_id"] is None and events[1]["previous_ledger_id"] == events[0]["ledger_id"],
            "OPENING_APPROVAL_CASH_OR_OWNER_CHAIN_DRIFT")
    expect = {"source_scope": native.CONTROL, "policy_scope": intent["strategy"], "strategy_id": strategy,
              "policy_id": intent["policy"]["config_id"], "policy_sha256": intent["policy_sha256"],
              "config_sha256": document(cfg)[1], "opening_baseline": {
                  "session_date": intent["baseline_session"], "event_upper_seq": 1, "ledger_snapshot_id": events[-1]["ledger_id"]},
              "native_snapshot_ids": {str(event["event_upper_seq"]): event["ledger_id"] for event in events},
              "opening_admission": {"plan_sha256": plan_ref["sha256"], "settlement_source": source_ref}}
    require(entry == expect, "OPENING_APPROVAL_EXACT_UNAPPROVED_REGISTRY_FIELDS_REQUIRED")
    if publishers_ref is not None:
        _, _, pubs, _ = sources.publisher_authority(intent["calendar"],
            entry | {"open_input_publishers": publishers_ref}, settled["run_id"])
        require(instant(pubs["authorized_at"]) <= instant(at), "OPENING_APPROVAL_PUBLISHER_AUTHORITY_NOT_YET_VISIBLE")
    return intent, settled


def draft(state, catalog, owner, bundle, *, purpose, publishers_ref=None, clock=replay.now):
    """Reopen the exact immutable plan and its source without writing the policy store or catalog."""
    store = cold.isolated_state(private(state))
    at = cold.now_text(clock)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        intent, settled = validate_inputs(store, db, owner, bundle, purpose, publishers_ref, at)
        require(not store.read_owner(db, opening.KIND, owner), "OPENING_APPROVAL_OPENING_ALREADY_ADMITTED")
        base, _ = current(catalog, intent["calendar"])
    return {"schema": APP, "scope": CONTROL, "owner": owner, "run_id": settled["run_id"],
            "policy_scope": intent["strategy"], "strategy_id": intent.get("strategy_id", intent["strategy"]),
            "policy_sha256": intent["policy_sha256"], "initial_cash": intent["request"]["initial_cash"],
            "fee_bps": intent["request"]["fee_bps"],
            "first_session": intent["first_session"], "first_decision_at": intent["request"]["first_decision_at"],
            "purpose": purpose, "publishers": publishers_ref, "bundle": bundle, "created_at": at, "base_head_sha256": base}


@contextmanager
def writer(catalog):
    path = private(catalog) / ".opening-private-writer.lock"
    fd = os.open(path, O_CREAT | O_NOFOLLOW | O_RDWR, 0o600)
    with os.fdopen(fd, "r+b") as lock:
        value = os.fstat(lock.fileno())
        require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1, "OPENING_APPROVAL_PRIVATE_WRITER_PATH")
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def validate_application(application, expected_sha, intent, settled, at):
    require(application["schema"] == APP and application["scope"] == CONTROL
            and document(application)[1] == expected_sha
            and application["run_id"] == settled["run_id"]
            and application["policy_scope"] == intent["strategy"]
            and application["strategy_id"] == intent.get("strategy_id", intent["strategy"])
            and application["policy_sha256"] == intent["policy_sha256"]
            and application["initial_cash"] == intent["request"]["initial_cash"]
            and application["fee_bps"] == intent["request"]["fee_bps"]
            and application["first_session"] == intent["first_session"]
            and application["first_decision_at"] == intent["request"]["first_decision_at"]
            and instant(settled["sealed_at"]) <= instant(application["created_at"]) <= instant(at),
            "OPENING_APPROVAL_DRAFT_BINDING_CHANGED")


def publish_control(state, catalog, application, expected_sha, *, conversation, clock=replay.now):
    """Issue only private CONTROL versions after verifying a labelled in-memory control conversation."""
    from provenance import verify_control

    store = cold.isolated_state(private(state))
    require(application["scope"] == CONTROL and document(application)[1] == expected_sha,
            "OPENING_APPROVAL_APPLICATION_SHA_OR_SCOPE_WRONG")
    # Failed provenance or stale policy needs no private writer reservation.
    before = cold.now_text(clock)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        intent, settled = validate_inputs(store, db, application["owner"], application["bundle"],
                                          application["purpose"], application["publishers"], before)
        validate_application(application, expected_sha, intent, settled, before)
        verify_control(conversation, application, expected_sha, before)
    with writer(catalog), replay.transaction(store) as db:
        at = cold.now_text(clock)
        intent, settled = validate_inputs(store, db, application["owner"], application["bundle"],
                                          application["purpose"], application["publishers"], at)
        validate_application(application, expected_sha, intent, settled, at)
        proof = verify_control(conversation, application, expected_sha, at)
        head_sha, registry = current(catalog, intent["calendar"])
        run = application["run_id"]
        row = application["bundle"]["unapproved_registration_fields"].copy()
        row["opening_admission"] = row["opening_admission"] | {"authorized_at": proof["authorized_at"]}
        row["approval_release"] = {"owner": application["owner"], "application_sha256": expected_sha,
                                   "purpose": application["purpose"], "source": proof}
        if application["publishers"] is not None:
            row["open_input_publishers"] = application["publishers"]
        if run in registry["runs"]:
            require(registry["runs"][run] == row, "OPENING_APPROVAL_COMPETING_APPLICATION_FOR_RUN")
            return {"status": "replayed_private", "registry": json.loads((catalog / "CURRENT.json").read_bytes())["registry"]}
        require(not store.read_owner(db, opening.KIND, application["owner"]), "OPENING_APPROVAL_OPENING_ALREADY_ADMITTED")
        require(not any(old["approval_release"]["owner"] == application["owner"] for old in registry["runs"].values()),
                "OPENING_APPROVAL_FIRST_SESSION_ALREADY_OWNED")
        require(head_sha == application["base_head_sha256"], "OPENING_APPROVAL_COMPETING_RELEASE_REVIEW_REQUIRED")
        updated = registry | {"runs": registry["runs"] | {run: row}}
        raw, digest = document(updated)
        destination = catalog / f"registry.{digest}.json"
        io["install_catalog"](destination, raw.encode(), 0o600)
        ref = record_ref(destination)
        head = catalog / "CURRENT.json"
        new_head = {"schema": POINTER, "registry": ref, "prior_head_sha256": head_sha}
        # Recheck the time/policy with the same SQLite reservation just before publication.
        last_at = cold.now_text(clock)
        confirmed_intent, confirmed_settlement = validate_inputs(
            store, db, application["owner"], application["bundle"], application["purpose"],
            application["publishers"], last_at)
        require((confirmed_intent, confirmed_settlement) == (intent, settled),
                "OPENING_APPROVAL_INPUT_CHANGED_BEFORE_SWITCH")
        require(verify_control(conversation, application, expected_sha, last_at) == proof
                and document(application)[1] == expected_sha, "OPENING_APPROVAL_EVIDENCE_CHANGED_BEFORE_SWITCH")
        require(current(catalog, intent["calendar"])[0] == head_sha, "OPENING_APPROVAL_HEAD_CHANGED_BEFORE_SWITCH")
        with io["sibling_bytes"](head, document(new_head)[0].encode(), 0o600) as temp:
            os.replace(temp, head)
        io["fsync_dir"](catalog)
        require(current(catalog, intent["calendar"])[1] == updated, "OPENING_APPROVAL_PRIVATE_RELEASE_READBACK_DRIFT")
        return {"status": "published_private", "registry": ref}
