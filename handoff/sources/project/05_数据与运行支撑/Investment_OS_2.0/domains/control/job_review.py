"""Read-only diagnostics for research jobs. Never acquire the queue or repair bindings."""
from collections import Counter
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import sqlite3

from domains.research_integrations import store
from domains.portal.routes import _artifact
from . import contracts, storage
from .contracts import _require


HOST_PIN = "LANCHUAN_REVIEWED_JOBS_SHA256"
STATES = {"queued", "running", "not_started", "interrupted", "succeeded", "failed", "cancelled"}
REASONS = {
    "INTEGRATION_JOB_TIMEOUT": "执行超时",
    "INTEGRATION_WORKER_FAILED": "工作进程异常",
    "INTEGRATION_RESULT_REJECTED": "结果未通过核验",
    "OUTCOME_UNKNOWN": "执行结果未确认",
    "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION": "当时缺少知识来源",
    "POLICY_VALIDATION_SOURCE_UNAVAILABLE": "缺少配置核验来源",
    "NATIVE_REPORT_NOT_YET_AVAILABLE": "原报告尚不可用",
    "CASHFLOW_SEC_INPUTS_INCOMPLETE_OR_LATE": "财报输入不全或到达过晚",
    "CASHFLOW_SEC_SOURCE_NOT_ACCEPTED": "财报来源未获接收",
    "UNVERIFIED_OR_CHANGED_INPUT": "输入未核实或已变化",
    "INTEGRATION_DISABLED": "工具已停用",
    "STOPPED_BEFORE_START": "启动前停止",
}


def _manifest(state, anchor):
    _require(state == storage.STATE and os.environ.get(HOST_PIN) == anchor)
    manifest = _artifact(state, anchor)
    contracts._fields(manifest, {"schema", "scope", "status", "as_of", "expires_at", "pins"})
    _require(manifest["schema"] == "portal-job-source-v1" and manifest["scope"] == "audit_only"
             and manifest["status"] == "active")
    _require(contracts._time(manifest["as_of"]) <= datetime.now(UTC) < contracts._time(manifest["expires_at"]))
    pins = manifest["pins"]
    _require(type(pins) is dict and pins)
    for key, pin in pins.items():
        _require(store.IDENTIFIER.fullmatch(key))
        contracts._hash(pin)
    _require(len(set(pins.values())) == len(pins))
    return manifest


def _original(state, manifest, key):
    """Read only the host-pinned original, never reconstruct a proof from jobs."""
    if key not in manifest["pins"]:
        return None
    original = _artifact(state, manifest["pins"][key])
    _require(type(original) is dict)
    fields = {"id", "operation", "params", "created_at", "status"}
    if "effect" in original:
        fields.update({"started_at", "effect", "observed_at"})
    contracts._fields(original, fields)
    op = original["operation"]
    _require(original["status"] == "active" and original["id"] == key and op in store.OPERATIONS)
    raw = store.canonical(store.validate_params(op, original["params"]))
    created = contracts._time(original["created_at"])
    as_of = contracts._time(manifest["as_of"])
    _require(created <= as_of)
    result = dict(id=key, input_sha256=store.digest([key, op, raw]), created_at=original["created_at"])
    if "effect" in original:
        _require(created <= contracts._time(original["started_at"]) <= contracts._time(original["observed_at"]) <= as_of)
        result.update(started_at=original["started_at"], effect=original["effect"], observed_at=original["observed_at"])
    return result


def _host_review(state, anchor, review):
    try:
        manifest = _manifest(state, anchor)

        def source_reader(key):
            _require(os.environ.get(HOST_PIN) == anchor)
            return _original(state, manifest, key)

        items = review(source_reader)
        storage.verify_state(state)
        # Reopen positive originals at the response boundary, including withdrawal mid-read.
        for item in items:
            if item["source"] == "matched":
                _require(os.environ.get(HOST_PIN) == anchor)
                _artifact(state, manifest["pins"][item["id"]])
        _require(_manifest(state, anchor) == manifest and os.environ.get(HOST_PIN) == anchor)
        return "verified", items
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError, RecursionError):
        return "invalid", review(None)


def _input(row):
    try:
        op, raw = row["operation"], row["params"]
        if op in store.OPERATIONS and store.canonical(store.validate_params(op, json.loads(raw))) == raw:
            # Jobs.submit binds the canonical JSON string, not a decoded object.
            return store.digest([row["id"], op, raw])
    except (ValueError, TypeError, RecursionError):
        pass
    return None


def _time(value):
    if isinstance(value, str):
        try:
            at = datetime.fromisoformat(value)
            if at.utcoffset() is not None:
                return at
        except ValueError:
            pass
    return None


def _compare(reader, row, expected, binding, unknown):
    if not reader or not expected:
        return "unverified", None
    try:
        proof = reader(row["id"])
    except Exception:
        return "unavailable", None
    if proof is None:
        return "unverified", None
    fields = {"id", "input_sha256"}
    attempt = fields | {"created_at", "started_at", "effect"}
    if (type(proof) is not dict or set(proof) not in (fields, fields | {"created_at"}, attempt, attempt | {"observed_at"})
            or proof["id"] != row["id"] or proof["input_sha256"] != expected
            or proof.get("created_at", row["created_at"]) != row["created_at"] or binding == "mismatch"):
        return "conflict", None
    if "effect" not in proof:
        return "matched", None
    created, started = _time(row["created_at"]), _time(row["started_at"])
    ended, observed = _time(row["ended_at"]), _time(proof.get("observed_at"))
    if (not unknown or not created or not started or started < created
            or proof["started_at"] != row["started_at"]
            or proof["effect"] not in ("observed", "none_observed")
            or ("observed_at" in proof and (not ended or not observed or not started <= ended <= observed))
            or (proof["effect"] == "none_observed" and row["artifact_present"])):
        return "conflict", None
    return "matched", proof["effect"]


def _work(root, identifier):
    folder = root / "work"
    if folder.is_symlink():
        return "unsafe"
    path = folder / identifier
    try:
        path.lstat()
    except FileNotFoundError:
        return "absent"
    return "present" if path.is_dir() and not path.is_symlink() else "unsafe"


def _review(row, root, disabled, active, unresolved, successes, reader):
    key, op = row["id"], row["operation"]
    if not isinstance(key, str) or not store.IDENTIFIER.fullmatch(key) or row["status"] not in STATES:
        raise ValueError
    expected = _input(row)
    binding = ("missing" if row["binding_id"] is None else
               "matched" if expected and row["input_sha256"] == expected else "mismatch")
    unknown = store.outcome_unknown(row)
    source, effect = _compare(reader, row, expected, binding, unknown)
    work = _work(root, key)
    started, ended = _time(row["started_at"]), _time(row["ended_at"])
    elapsed = round((ended - started).total_seconds(), 3) if started and ended and ended >= started else None
    pair = op, row["params"]
    checks = []
    if unknown:
        checks.append("按原编号、启动时间和输入查执行回执及下游影响，禁止重发")
    elif row["status"] != "not_started":
        checks.append("仅从未启动的待恢复作业可进入恢复检查")
    if not expected:
        checks.append("操作或输入无效")
    if binding != "matched":
        checks.append("缺原始绑定，不可补签" if binding == "missing" else "输入与绑定不符")
    if source != "matched":
        checks.append("独立证据冲突" if source == "conflict" else "待查独立提交凭证")
    if row["status"] == "not_started":
        if row["started_at"] is not None or row["artifact_present"] or work != "absent":
            checks.append("存在启动、产物或工作路径疑点")
        if pair in unresolved:
            checks.append("同输入另有结果未明的作业")
        if op.split(".", 1)[0] in disabled or active >= 16:
            checks.append("工具停用或队列已满")
        if op in {"mlflow.archive", "vibe.cashflow"}:
            checks.append("需重验上游原件及用途")
    return dict(id=key, operation=op if op in store.OPERATIONS else "unknown",
                label=store.OPERATIONS[op][1] if op in store.OPERATIONS else "未识别操作",
                status=row["status"], reason=REASONS.get(row["error"], "其他异常" if row["error"] else ""),
                started_at=started.isoformat() if started else None, elapsed_seconds=elapsed,
                binding=binding, input_valid=bool(expected), source=source, outcome_unknown=unknown,
                effect=effect, other_successes=successes[pair] - int(row["status"] == "succeeded") if unknown else 0,
                work=work, artifact=bool(row["artifact_present"]), checks=checks, allow_retry=False)


def summary(state: Path, *, source_reader=None):
    """The registered state uses only the current host pin. Isolated tests may inject a reader.

    Return None or {id, input_sha256} using the original submission digest. For unknown
    results only, add exact created_at, started_at and effect ('observed' or 'none_observed')
    from the independent execution record. Never use request fields or this DB as proof.
    A match is informational only and never resolves the stored job or grants permission.
    """
    try:
        jobs = store.JobReader(state)
        jobs.verify()
        if storage.regular_file(jobs.db.with_name("jobs.sqlite3-journal")):
            raise RuntimeError
        before = jobs.db.lstat()
        with jobs.connection() as db:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("BEGIN")
            disabled = {r[0] for r in db.execute("SELECT tool FROM disabled")}
            rows = db.execute("""SELECT j.id,operation,params,status,error,created_at,started_at,ended_at,
                (artifact IS NOT NULL OR artifact_sha256 IS NOT NULL) AS artifact_present,
                b.id AS binding_id,b.input_sha256 FROM jobs j LEFT JOIN job_bindings b ON j.id=b.id
                ORDER BY created_at DESC, j.id""").fetchall()
            if len({r["id"] for r in rows}) != len(rows):
                raise ValueError
        active = sum(r["status"] in ("queued", "running") for r in rows)
        unknown = {(r["operation"], r["params"]) for r in rows if store.outcome_unknown(r)}
        successes = Counter((r["operation"], r["params"]) for r in rows if r["status"] == "succeeded")

        def review(reader):
            return [_review(r, jobs.root, disabled, active, unknown, successes, reader) for r in rows]

        anchor = os.environ.get(HOST_PIN) if jobs.state == storage.STATE else None
        manifest_status = "missing_host_digest" if jobs.state == storage.STATE else "isolated"
        if anchor:
            manifest_status, items = _host_review(jobs.state, anchor, review)
        else:
            items = review(None if jobs.state == storage.STATE else source_reader)
        after = jobs.db.lstat()
        if not os.path.samestat(before, after) or before.st_mtime_ns != after.st_mtime_ns:
            raise RuntimeError
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError, OverflowError):
        return dict(status="unavailable", read_only=True, total=None, jobs=[])
    items.sort(key=lambda item: not item["outcome_unknown"])
    counts = Counter(item["binding"] for item in items)
    return dict(status="ok", read_only=True, manifest=manifest_status, total=len(items), jobs=items, missing=counts["missing"],
                matched=counts["matched"], mismatch=counts["mismatch"],
                unknown_outcomes=sum(item["outcome_unknown"] for item in items))
