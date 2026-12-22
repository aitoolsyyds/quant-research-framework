"""Read an issuer-pinned, complete snapshot of real feature reviews. No write/approval APIs.

Only the host may rotate or withdraw the anchor. The issuer authenticates the
originals and identities before pinning a complete snapshot. Every GET reads the
anchor and originals again; an independent verification is not a running grant.
"""
from collections import Counter
from datetime import UTC, datetime
from graphlib import TopologicalSorter
import json
import os
import sqlite3

from domains.control import proofs, readiness, storage
from domains.control.contracts import _fields, _hash, _require, _text, _time, digest
from domains.data_support.releases import release_status
from domains.portal.routes import _artifact, _unique

ANCHOR = storage.PORTAL / "configs/portal-acceptance.json"
CONTROLS = {"D00-05", "D00-07", "D00-10"}
ERRORS = (OSError, ValueError, TypeError, KeyError, IndexError, RuntimeError,
          OverflowError, AttributeError, sqlite3.Error)
STEPS = ("input", "output", "received", "consumed", "review")


def _anchor():
    if not storage.regular_file(ANCHOR):
        return None
    st = ANCHOR.stat()
    _require(ANCHOR.resolve() == ANCHOR and st.st_uid == os.getuid() and not st.st_mode & 0o022)
    pointer = json.loads(ANCHOR.read_bytes(), object_pairs_hook=_unique)
    _fields(pointer, {"schema", "sha256"})
    _require(pointer["schema"] == "reviewed-acceptance-v1")
    _hash(pointer["sha256"])
    return pointer["sha256"]


def _controls(state):
    summary = readiness.summary(state, **proofs.callbacks(state))
    _require(summary["status"] == "ok")
    return {k for k, v in summary["checks"].items() if v["status"] == "verified"}


def _event(read, pin, role, context, previous, earliest, cutoff):
    _hash(pin)
    event = read(pin)
    _fields(event, {"role", "binding", "parent", "actor", "at", "source", "outcome"})
    _require(event["role"] == role and event["binding"] == context and event["parent"] == previous)
    _require(event["outcome"] == ("consumed" if role == "consumed" else "passed"))
    _text(event["actor"])
    at = _time(event["at"])
    _require(earliest <= at <= cutoff)
    _hash(event["source"])
    original = read(event["source"])
    _fields(original, {"scope", "role", "binding", "actor", "at", "parent", "outcome", "record"})
    _require(original["scope"] == "real_business" and type(original["record"]) is dict
             and original["record"] and all(original[k] == v for k, v in event.items() if k != "source"))
    _check_original(original["record"])
    return at, event["actor"]


def _check_original(value):
    if type(value) is list:
        for item in value:
            _check_original(item)
    elif type(value) is dict:
        for k, v in value.items():
            if k in {"revoked", "withdrawn", "synthetic", "fixture", "preview", "research_only"}:
                _require(v is False)
            if k in {"revoked_at", "withdrawn_at"}:
                _require(v is None)
            _check_original(v)
    elif type(value) is str:
        _require(value.strip().lower() not in {"07t", "research_trial_v32", "research-watch-v3",
                 "research_only", "isolated_ui", "isolated_program", "synthetic", "revoked", "withdrawn"})


def _chain(row, evidence, read, cutoff, release, controls, accepted):
    _fields(evidence, {"batch", "purposes", "version", "upstream", "events", "formal", "ui"})
    code = row["id"]
    _require(row["states"]["program"] == row["states"]["independent"] == "passed")
    technical = row["recheck_receipt"]
    _require(technical["passed"] is True)
    _hash(technical["sha256"])
    _require(code not in CONTROLS or code in controls, "control")
    deps = row["formal_dependencies"]
    _require(all(k in accepted for k in deps), "upstream")
    _require(evidence["upstream"] == {k: accepted[k]["review"] for k in deps}, "upstream")
    batch = _text(evidence["batch"])
    purposes = evidence["purposes"]
    _require(type(purposes) is list and sorted(set(purposes)) == purposes)
    _require(all(not accepted[k]["version"] or accepted[k]["version"] == evidence["version"]
                 for k in deps), "upstream")
    if row["business_status"] == "待正式数据交接" or purposes:
        _require(purposes and release.get("status") == "PUBLISHED" and
                 evidence["version"] == _text(release["version"]) and
                 set(purposes) <= set(release["eligible"]), "release")
    else:
        _require(evidence["version"] is None)
    events = evidence["events"]
    _fields(events, STEPS)
    ctx = digest(dict(feature=code, scope="real_business", code=technical["sha256"],
                      criterion=row["criterion"], batch=batch, purposes=purposes,
                      version=evidence["version"], upstream=evidence["upstream"]))
    start = _time(technical["completed"])
    at = max([start] + [accepted[k]["at"] for k in deps])
    actors = {}
    previous = None
    for step in STEPS:
        at, actors[step] = _event(read, events[step], step, ctx, previous, at, cutoff)
        previous = events[step]
    _require(actors["received"] == actors["consumed"] != actors["output"]
             and actors["review"] not in {actors["output"], actors["input"], actors["received"]})
    return dict(review=previous, at=at, context=ctx, actors=set(actors.values()), version=evidence["version"])


def _final(row, evidence, verified, read, cutoff, approved, now):
    data = evidence["formal"]
    _fields(data, {"authorization", "decision"})
    _require(row["states"]["ui"] == "passed" or verified.get("ui"))
    _require(all(dep in approved for dep in row["formal_dependencies"]), "upstream")
    grant = read(data["authorization"])
    _fields(grant, {"scope", "binding", "issued_at", "expires_at", "disposition", "issuer", "revision", "original"})
    _require(grant["scope"] == "business_acceptance" and grant["binding"] == verified["context"]
             and grant["disposition"] == "grant" and type(grant["revision"]) is int
             and grant["revision"] > 0 and _text(grant["issuer"]) not in verified["actors"])
    _require(_time(grant["issued_at"]) <= verified["at"] <= now < _time(grant["expires_at"]))
    _hash(grant["original"])
    native = read(grant["original"])
    _fields(native, {"claims", "native_ref"})
    _require(_text(native["native_ref"]) and native["claims"] == {k:v for k,v in grant.items() if k!="original"})
    parent = digest(dict(review=verified["review"], authorization=data["authorization"],
                         ui=verified.get("ui") or row["ui_receipt"],
                         upstream={k: approved[k]["decision"] for k in row["formal_dependencies"]}))
    after = max([verified["at"], verified.get("ui_at", verified["at"])] +
                [approved[k]["at"] for k in row["formal_dependencies"]])
    at, reviewer = _event(read, data["decision"], "formal", verified["context"], parent, after, cutoff)
    _require(reviewer not in verified["actors"] and reviewer != grant["issuer"])
    return dict(decision=data["decision"], at=at)


def _verify(result, index, read, release, controls, now):
    _fields(index, {"schema", "scope", "checklist", "stage", "as_of", "expires_at", "items"})
    cutoff = _time(index["as_of"])
    _require(index["schema"] == "portal-acceptance-v1" and index["scope"] == "real_business"
             and index["checklist"] == result["checklist_sha256"] and index["stage"] == result["stage_sha256"]
             and cutoff <= now < _time(index["expires_at"]))
    rows = {r["id"]: r for r in result["items"]}
    items = index["items"]
    _require(type(items) is dict and items.keys() <= rows.keys())
    accepted, approved, alerts = {}, {}, {}
    graph = {k: row["formal_dependencies"] for k, row in rows.items()}
    for code in TopologicalSorter(graph).static_order():
        if code not in items:
            continue
        row, evidence = rows[code], items[code]
        try:
            verified = _chain(row, evidence, read, cutoff, release, controls, accepted)
        except ERRORS as error:
            alerts[code] = str(error) if str(error) in ("release", "control", "upstream") else "invalid"
            continue
        accepted[code] = verified
        if evidence["ui"] is not None:
            try:
                at, actor = _event(read, evidence["ui"], "browser", verified["context"],
                                   verified["review"], verified["at"], cutoff)
                _require(actor not in verified["actors"])
                verified.update(ui=evidence["ui"], ui_at=at)
            except ERRORS:
                alerts[code] = "ui"
                continue
        if evidence["formal"] is not None:
            try:
                approved[code] = _final(row, evidence, verified, read, cutoff, approved, now)
            except ERRORS:
                alerts[code] = "formal"
    return accepted, approved, alerts

def _apply(result, verified, index):
    accepted, approved, alerts = verified
    for row in result["items"]:
        code = row["id"]
        if code in alerts:
            row["review_issue"] = alerts[code]
        if code not in accepted:
            continue
        receipt = accepted[code]
        row["states"]["integration"] = "passed"
        row["review_ref"] = receipt["review"]
        row["business_status"] = "真实联验通过"
        row["next_step"] = "核对正式授权、界面操作和独立验收原件"
        row["gaps"] = []
        if "ui" in receipt:
            row["states"]["ui"] = "passed"
            row["ui_receipt"] = receipt["ui"]
        if code in approved:
            row["states"]["formal"] = "passed"
            row["business_status"] = "正式验收通过"
            row["next_step"] = "本版验收通过，运行权限另行核对"
            row["formal_ref"] = approved[code]["decision"]
        row["formal_condition"] = row["next_step"]
    result["business_counts"] = dict(Counter(
        "本次范围通过" if r["business_status"] == "仅管理行为通过" else r["business_status"]
        for r in result["items"]))
    result["review"] = dict(status="partial" if alerts else "verified", rejected=len(alerts),
                            as_of=index["as_of"], expires_at=index["expires_at"])


def project(result, state):
    """Optional overlay. Never carry a positive result across requests or source rotation."""
    result["review"] = {"status": "absent"}
    if state != storage.STATE:
        return
    try:
        anchor = _anchor()
        if not anchor:
            return
        _require(not result["issues"] and len(result["items"]) == result["total"] == 148)
        storage.verify_state(state)
        seen = set()

        def read(key):
            _hash(key)
            value = _artifact(state, key)
            seen.add(key)
            return value

        index = read(anchor)
        release = release_status()
        controls = _controls(state)
        now = datetime.now(UTC)
        checked = _verify(result, index, read, release, controls, now)
        for pin in seen:
            _artifact(state, pin)
        storage.verify_state(state)
        _require(release == release_status() and controls == _controls(state) and _anchor() == anchor)
        end = datetime.now(UTC)
        _require(now <= end < _time(index["expires_at"]))
        for key in checked[1]:
            _require(end < _time(read(index["items"][key]["formal"]["authorization"])["expires_at"]))
        _apply(result, checked, index)
    except ERRORS:
        result["review"] = {"status": "invalid"}
        result["issues"].append("ACCEPTANCE_UNVERIFIED")
