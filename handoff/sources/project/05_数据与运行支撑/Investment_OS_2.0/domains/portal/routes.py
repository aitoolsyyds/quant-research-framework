"""Loopback, read-only workspace. Every fetch rechecks the volume and the run.

Control manifests bind `portal.snapshot` and `portal.access` separately. The
matching UTF-8 JSON objects live in state as portal-<canonical SHA256>.json.
Only the local host publishes snapshots / grants, never this route.
"""
from datetime import UTC, datetime
import json
import os
import sqlite3
import stat
from urllib.parse import parse_qsl

from domains.control import service, storage
from domains.control.contracts import _hash, _time, digest
from . import account
from .workspace import PAGES, Workspace, WorkspaceError, _check

API = "/api/workspace"
FIELDS = {"run_id", "account_id", "page", "record_id", "snapshot_sha256", "filters", "export"}


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Duplicate field")
    return obj


def _artifact(state, key):
    _hash(key)
    path = state / ("portal-" + key + ".json")
    if not storage.regular_file(path):
        raise WorkspaceError("SOURCE_NOT_AVAILABLE", 503)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as source:
        identity = os.fstat(source.fileno())
        _check(stat.S_ISREG(identity.st_mode) and identity.st_nlink == 1
               and identity.st_dev == state.stat().st_dev)
        value = json.load(source, object_pairs_hook=_unique)
        _check(os.path.samestat(identity, path.lstat()) and digest(value) == key, "ARTIFACT_CHANGED")
        return value


def _current_permissions(state, access, snapshot):
    """Recheck the two permissions separately. A later export withdrawal keeps read-only access."""
    refs = access.get("decision_refs")
    permissions = access["permissions"]
    _check(type(refs) is dict and set(permissions) <= {"read", "export"}
           and set(permissions) == refs.keys(), "READ_FORBIDDEN", 403)
    allowed = []
    for name in ("read", "export"):
        if name not in refs:
            continue
        ref = refs[name]
        _check(type(ref) is dict and ref.keys() == {"decision_id", "revision"}, "READ_FORBIDDEN", 403)
        request = dict(ref, subject=access["account_id"], scope="portal." + name,
                       object_id=access["run_id"], object_version=access["snapshot_sha256"],
                       amount_minor=0, currency=snapshot["currency"])
        decision = service.dispatch("authority.check_decision", request, state=state)
        if decision["status"] == "applicable":
            allowed.append(name)
    _check("read" in allowed, "READ_FORBIDDEN", 403)
    return allowed


def _read_run(state, run_id, account_id, now):
    state = storage.verify_state(state)
    try:
        receipt = service.dispatch("contracts.get_run", {"run_id": run_id}, state=state)
    except ValueError as error:
        if str(error) == "EVIDENCE_MISSING":
            raise WorkspaceError("RUN_NOT_FOUND", 404) from error
        raise
    m = receipt["manifest"]
    _check(m["run_id"] == run_id and receipt["digest"] == digest(m)
           and receipt["status"] == "recorded" and not receipt["gaps"]
           and not m["exit_code"] and m["component"] == "Portal", "RUN_NOT_READY")
    files = m["artifacts"]
    _check("portal.access" in files, "READ_FORBIDDEN", 403)
    access = _artifact(state, files["portal.access"])
    _check(type(access) is dict, "READ_FORBIDDEN", 403)
    pin = files["portal.snapshot"]
    _check(access["account_id"] == account_id and access["run_id"] == run_id
           and access["snapshot_sha256"] == pin and access["status"] == "active"
           and _time(access["effective_at"]) <= _time(now) < _time(access["expires_at"])
           and type(access["permissions"]) is list and "read" in access["permissions"],
           "READ_FORBIDDEN", 403)
    row = _artifact(state, pin)
    _check(type(row) is dict, "INVALID_SNAPSHOT")
    permissions = access["permissions"]
    if account.RECORDS in m["inputs"] or "decision_refs" in access:
        permissions = _current_permissions(state, access, row)
    if (row.get("source_ref") == account.SCHEMA or "account_sources_sha256" in row
            or account.SOURCE in m["inputs"] or account.REVIEW in files):
        _check(account.REVIEW in files and account.SOURCE in m["inputs"], "ACCOUNT_REVIEW_MISSING")
        review = _artifact(state, files[account.REVIEW])
        account.check_review(row, review, m, access.get("last_verified_at"))
    _check(m["scope"] == row["scope"] and m["config"]["version"] == row["config_id"]
           and m["config"]["digest"] == row["config_sha256"]
           and m["ledger"]["digest"] == row["ledger_snapshot_sha256"]
           and m["ledger"]["ledger_id"] == row["ledger_id"]
           and m["ledger"]["event_upper_seq"] == row["event_upper_seq"]
           and _time(row["published_at"]) <= _time(m["as_of"]) <= _time(receipt["recorded_at"]) <= _time(now),
           "RUN_BINDING_MISMATCH")
    storage.verify_state(state)
    return row, access, permissions, receipt["digest"]


def _workspace(source, run_id, account_id, now):
    row, access, permissions, _ = source
    return Workspace(row, run_id=run_id, account_id=account_id, now=now,
                     expected_sha256=access["snapshot_sha256"],
                     permissions=permissions, last_verified_at=access.get("last_verified_at"),
                     corrections=access.get("corrections", ()), clickup=access.get("clickup"))


def open_run(state, run_id, account_id, now):
    return _workspace(_read_run(state, run_id, account_id, now), run_id, account_id, now)


def _parameters(raw):
    try:
        q = _unique(parse_qsl(raw, strict_parsing=True, keep_blank_values=True,
                              errors="strict", max_num_fields=len(FIELDS)))
        if (not q.keys() <= FIELDS or not {"run_id", "account_id"} <= q.keys()
                or any(not v or not v.isprintable() or v.strip() != v for v in q.values())
                or q.get("export", "0") not in ("0", "1")
                or q.get("page", "overview") not in PAGES):
            raise ValueError
        if q.get("export") == "1" or "record_id" in q or "filters" in q:
            _hash(q["snapshot_sha256"])
        if "snapshot_sha256" in q:
            _hash(q["snapshot_sha256"])
        if "filters" in q:
            q["filters"] = json.loads(q["filters"], object_pairs_hook=_unique)
            if type(q["filters"]) is not dict:
                raise ValueError
        return q
    except (TypeError, ValueError, KeyError, RecursionError) as error:
        raise WorkspaceError("INVALID_QUERY", 400) from error


def _watch_expired(snapshot, result, now):
    # A missing factors page can mask an expired snapshot with a gap status.
    cutoff = _time(now)
    expiry = snapshot.get("expires_at")
    return ((expiry is not None and _time(expiry) <= cutoff)
            or any(row.get("valid_until") and _time(row["valid_until"]) <= cutoff
                   for row in result.get("items") or ()))


def _research_boards(state, source, manifest, now, checks):
    from .research_watch_v3 import BOARDS, read_line

    row, access, _, _ = source
    approved = access["watch"]
    _check("decision_refs" in access and type(approved) is dict, "READ_FORBIDDEN", 403)
    _check(set(approved) <= {"portal.watch." + k for k in BOARDS}, "WATCH_BINDING")
    sample = state != storage.STATE
    _check(sample == (row["scope"] == "synthetic_only"), "WATCH_SCOPE")
    result = {}
    for line in BOARDS:
        key = "portal.watch." + line
        if key not in approved:
            result[line] = {"status": "missing"}
            continue
        try:
            pin = approved[key]
            _check(pin == manifest["inputs"][key], "WATCH_BINDING")
            plan = _artifact(state, pin)
            proof_key = "portal.qualification." + line
            binding = None
            if not sample or proof_key in manifest["inputs"]:
                binding = _artifact(state, manifest["inputs"][proof_key])
                _check(type(binding) is dict, "WATCH_PROOF")
            result[line] = read_line(state if sample else storage.guard.ROOT, plan,
                                     line=line, cutoff=row["published_at"], qualification=binding,
                                     now=now, checks=checks)
        except (WorkspaceError, OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError, RuntimeError):
            result[line] = {"status": "invalid"}
    return result


def get(handler, url):
    host = "127.0.0.1:" + str(handler.server.server_port)
    if handler.headers.get_all("Host") != [host] or handler.headers.get("Sec-Fetch-Site") not in (
            None, "none", "same-origin") or handler.headers.get("Origin") not in (None, "http://" + host):
        return handler.send_json(403, {"error": "ORIGIN_FORBIDDEN"})
    try:
        q = _parameters(url.query)
        state, run_id, account_id = handler.state_dir, q["run_id"], q["account_id"]
        now = datetime.now(UTC).isoformat()
        source = _read_run(state, run_id, account_id, now)
        model = _workspace(source, run_id, account_id, now)
        exporting = q.get("export") == "1"
        query = model.export if exporting else model.query
        page = q.get("page", None if exporting else "overview")
        result = query(page, filters=q.get("filters"), record_id=q.get("record_id"))
        _check(q.get("snapshot_sha256", result["snapshot_sha256"]) == result["snapshot_sha256"],
               "SNAPSHOT_MISMATCH")
        checks = {}
        if (page == "factors" and not exporting and "record_id" not in q and "filters" not in q
                and "watch" in source[1] and result["status"] != "expired"):
            if _watch_expired(source[0], result, now):
                result.update(status="expired", reason="VALIDITY_ENDED")
            else:
                manifest = service.dispatch("contracts.get_run", {"run_id": run_id}, state=state)["manifest"]
                _check(digest(manifest) == source[3], "RUN_BINDING_MISMATCH")
                result["watch"] = _research_boards(state, source, manifest, now, checks)
        # Recheck the permission and the lifetime of the data after reading the boards.
        checked_at = datetime.now(UTC).isoformat()
        _, _, permissions, manifest = _read_run(state, run_id, account_id, checked_at)
        _check(manifest == source[3], "RUN_BINDING_MISMATCH")
        _check(not exporting or "export" in permissions, "EXPORT_FORBIDDEN", 403)
        if checks:
            checked_at = datetime.now(UTC).isoformat()
            _check(_time(checked_at) < _time(source[1]["expires_at"]), "READ_FORBIDDEN", 403)
        if "watch" in result and _watch_expired(source[0], result, checked_at):
            result.pop("watch")
            result.update(status="expired", reason="VALIDITY_ENDED")
        elif "watch" in result:
            for line, recheck in checks.items():
                try:
                    recheck(checked_at)
                except (OSError, ValueError, RuntimeError):
                    result["watch"][line] = {"status": "invalid"}
        return handler.send_json(200, result)
    except WorkspaceError as error:
        return handler.send_json(error.status, dict(error=error.code, last_verified_at=error.last_verified_at))
    except (KeyError, TypeError, ValueError, RecursionError, OverflowError):
        return handler.send_json(409, {"error": "WORKSPACE_SOURCE_MISMATCH"})
    except (OSError, RuntimeError, sqlite3.Error):
        return handler.send_json(503, {"error": "WORKSPACE_SOURCE_UNAVAILABLE"})
