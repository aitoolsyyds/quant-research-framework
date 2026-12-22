"""Read the exact, controller-pinned 03 current registry release."""

from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat


SCHEMA = "03.managed_daily_close.registry.v1"
POINTER = "03.managed_current_close_registry_pointer.v1"
NATIVE_PROOF = "native_human_exact_version_read_only"
SHA256 = re.compile(r"[a-f0-9]{64}")
SESSION_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def _check(condition, code):
    if not condition:
        raise ValueError(code)


def _digest(value):
    return isinstance(value, str) and SHA256.fullmatch(value) is not None


def _object(pairs):
    value = dict(pairs)
    _check(len(value) == len(pairs), "MANAGED_REGISTRY_DUPLICATE_FIELD")
    return value


def _file(directory, filename):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(filename, flags, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        _check(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "MANAGED_REGISTRY_NONREGULAR_FILE")
        return stream.read()


def _document(raw):
    parsed = json.loads(raw, object_pairs_hook=_object)
    _check(isinstance(parsed, dict), "MANAGED_REGISTRY_EXPECTED_JSON_OBJECT")
    return parsed


def _filename(digest):
    return f"registry.{digest}.json"


def _release(directory, digest, baseline_sha, calendar, scope):
    raw = _file(directory, _filename(digest))
    _check(sha256(raw).hexdigest() == digest, "MANAGED_REGISTRY_RELEASE_HASH_MISMATCH")
    value = _document(raw)
    _check(set(value) == {"schema", "scope", "calendar", "runs", "release"} and
           value["schema"] == SCHEMA and value["scope"] == scope and value["calendar"] == calendar and
           isinstance(value["runs"], dict), "MANAGED_REGISTRY_RELEASE_SCHEMA_SCOPE_OR_CALENDAR")
    release = value["release"]
    _check(isinstance(release, dict) and set(release) == {"baseline_sha256", "prior_registry_sha256"} and
           release["baseline_sha256"] == baseline_sha and _digest(release["prior_registry_sha256"]),
           "MANAGED_REGISTRY_RELEASE_PARENT_INVALID")
    return value


def _approval_time(value):
    error = "MANAGED_REGISTRY_OPEN_EXECUTION_WINDOW_INVALID"
    _check(isinstance(value, str) and "T" in value, error)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as problem:
        raise ValueError(error) from problem
    _check(parsed.utcoffset() is not None, error)
    return parsed


def _execution_scope(approval, issued, admission, *, new):
    fields = {"open_input_publishers", "open_01_evidence", "opening_execution_window"}
    execution = issued["purpose"] == "opening_execution"
    if not new and "opening_execution_window" not in approval:
        # The old writer required a publisher reference for execution and had no window field.
        _check(("open_input_publishers" in approval) == execution, "MANAGED_REGISTRY_ADDED_RUN_APPROVAL_INVALID")
        return
    expected = fields if execution else set()
    _check(approval.keys() & fields == expected, "MANAGED_REGISTRY_OPEN_EXECUTION_AUTHORITY_REQUIRED")
    if not execution:
        return
    for role in ("open_input_publishers", "open_01_evidence"):
        ref = approval[role]
        _check(isinstance(ref, dict) and set(ref) == {"path", "sha256"} and isinstance(ref["path"], str)
               and _digest(ref["sha256"]), "MANAGED_REGISTRY_OPEN_EXECUTION_AUTHORITY_REQUIRED")
    window = approval["opening_execution_window"]
    _check(isinstance(window, dict) and set(window) == {"session_date", "decision_at", "open_at", "close_at"}
           and isinstance(window["open_at"], str) and window["session_date"] == window["open_at"][:10],
           "MANAGED_REGISTRY_OPEN_EXECUTION_WINDOW_INVALID")
    authorization, decision, opening, close = map(_approval_time, (
        admission["authorized_at"], window["decision_at"], window["open_at"], window["close_at"]))
    _check(authorization < decision < opening < close, "MANAGED_REGISTRY_OPEN_EXECUTION_WINDOW_INVALID")


def _added_approval(run, approval, scope, *, new=False):
    _check(_digest(run) and isinstance(approval, dict) and approval.get("source_scope") == scope,
           "MANAGED_REGISTRY_ADDED_RUN_SCOPE_INVALID")
    issued, admission = approval.get("approval_release"), approval.get("opening_admission")
    _check(isinstance(issued, dict) and isinstance(admission, dict) and
           set(issued) == {"owner", "application_sha256", "purpose", "source"} and
           _digest(issued["owner"]) and _digest(issued["application_sha256"]) and
           issued["purpose"] in {"cash_opening_only", "opening_execution"} and
           _digest(admission.get("plan_sha256")) and isinstance(admission.get("authorized_at"), str),
           "MANAGED_REGISTRY_ADDED_RUN_APPROVAL_INVALID")
    _execution_scope(approval, issued, admission, new=new)
    proof = issued["source"]
    _check(isinstance(proof, dict) and set(proof) == {"kind", "authorized_at", "session_id", "assistant", "user"} and
           proof["kind"] == NATIVE_PROOF and proof["authorized_at"] == admission["authorized_at"],
           "MANAGED_REGISTRY_NATIVE_APPROVAL_REQUIRED")
    session = proof["session_id"]
    refs = (proof["assistant"], proof["user"])
    _check(isinstance(session, str) and SESSION_ID.fullmatch(session) and
           all(isinstance(ref, dict) and set(ref) == {"path", "offset", "length", "sha256"} and
               isinstance(ref["path"], str) and Path(ref["path"]).is_absolute() and
               Path(ref["path"]).name.endswith(session + ".jsonl") and
               type(ref["offset"]) is int and ref["offset"] >= 0 and
               type(ref["length"]) is int and ref["length"] > 0 and _digest(ref["sha256"]) for ref in refs),
           "MANAGED_REGISTRY_NATIVE_APPROVAL_REFERENCE_INVALID")
    shown, human = refs
    _check(shown["path"] == human["path"] and shown["offset"] + shown["length"] <= human["offset"],
           "MANAGED_REGISTRY_NATIVE_APPROVAL_REFERENCE_INVALID")


def validate_new_approval(run, approval, scope):
    """Enforce today's required execution fields at the trusted write boundary."""
    _added_approval(run, approval, scope, new=True)


def read(catalog, project, baseline_path, baseline_sha, baseline, trusted_head, scope, *, activated=None):
    """Return a path/SHA view of this head and its exact retained ancestors."""
    baseline_version = {baseline_sha: (baseline_path, baseline)}
    try:
        directory = os.open(catalog, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    except FileNotFoundError:
        _check(trusted_head is None and activated is None, "MANAGED_REGISTRY_TRUSTED_HEAD_MISSING")
        return baseline_sha, baseline_version
    try:
        if activated is None:
            try:
                current = _file(directory, "CURRENT.json")
            except FileNotFoundError:
                _check(trusted_head is None, "MANAGED_REGISTRY_TRUSTED_HEAD_MISSING")
                return baseline_sha, baseline_version
            pointer = _document(current)
        else:
            pointer = {"schema": POINTER, "registry": activated}
        _check(set(pointer) == {"schema", "registry"} and pointer["schema"] == POINTER and
               isinstance(pointer["registry"], dict) and set(pointer["registry"]) == {"path", "sha256"},
               "MANAGED_REGISTRY_POINTER_SCHEMA_INVALID")
        ref = pointer["registry"]
        digest = ref["sha256"]
        _check(_digest(digest) and digest == trusted_head and digest != baseline_sha,
               "MANAGED_REGISTRY_UNTRUSTED_HEAD")
        _check(ref["path"] == (catalog / _filename(digest)).relative_to(project).as_posix(),
               "MANAGED_REGISTRY_POINTER_PATH_INVALID")

        reverse = []
        seen = set()
        head = digest
        while digest != baseline_sha:
            _check(digest not in seen, "MANAGED_REGISTRY_RELEASE_CYCLE")
            seen.add(digest)
            value = _release(directory, digest, baseline_sha, baseline["calendar"], scope)
            reverse.append((digest, value))
            digest = value["release"]["prior_registry_sha256"]
    finally:
        os.close(directory)

    versions = baseline_version
    runs = baseline["runs"]
    for digest, value in reversed(reverse):
        updated = value["runs"]
        _check(runs.keys() < updated.keys() and all(updated[run] == row for run, row in runs.items()),
               "MANAGED_REGISTRY_RELEASE_MUST_APPEND_WITHOUT_CHANGING_OLD_RUNS")
        owners = {row["approval_release"]["owner"] for row in runs.values() if "approval_release" in row}
        for run in updated.keys() - runs.keys():
            row = updated[run]
            _added_approval(run, row, scope)
            owner = row["approval_release"]["owner"]
            _check(owner not in owners, "MANAGED_REGISTRY_DUPLICATE_APPROVED_OPENING_OWNER")
            owners.add(owner)
        runs = updated
        versions[digest] = (catalog / _filename(digest), baseline | {"runs": runs})
    return head, versions
