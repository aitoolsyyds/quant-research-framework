"""Read-only boundary to the financial center. Nothing here builds or publishes data."""
from copy import deepcopy
import csv
import hashlib
import io
import json
import re
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from domains.control.storage import guard, PROJECT
from domains.control.tasks import _stamp
from .sources import asset_catalog

CENTER = guard.ROOT / "金融数据中心"
OFFICIAL = CENTER / "04_正式金融数据库"
LIVE = OFFICIAL / "当前正式版本.json"
USES = ("MOM12_1", "GP_AT", "ROC10", "NATR14", "RETURN_LABELS")
SNAPSHOT = "20261213-r1"
RULESET = "quality-v2.1-r1"
PLAN_SHA = "211c4b75f861a264cd7a31f8ed4a64bc75eec59627bc6e828c0028ed3aed04da"
FACTOR_INDEX = "c9a7d35c1ab9d5c95d624100afc9839f86efc071dcfc1f3c1339d76c4683a59f"


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _file(path, root, expected=None):
    path = Path(path)
    _check(path.is_absolute() and path.is_relative_to(root) and path.resolve(strict=True) == path,
           "unexpected source path")
    st = path.stat()
    _check(st.st_dev == root.stat().st_dev and path.is_file() and st.st_nlink == 1, "not a direct file")
    data = path.read_bytes()
    _check(expected is None or _sha(data) == expected, "source digest changed")
    return data


def _unique(pairs):
    obj = dict(pairs)
    _check(len(pairs) == len(obj), "duplicate manifest field")
    return obj


def _decode(data):
    obj = json.loads(data, object_pairs_hook=_unique)
    _check(type(obj) is dict, "not a manifest")
    return obj


def _official():
    """Mirror catalog.get_version without importing acquisition code into the Portal."""
    guard.require_external_output(OFFICIAL)
    _check(OFFICIAL.resolve(strict=True) == OFFICIAL and OFFICIAL.is_dir(), "formal store missing")
    if not LIVE.exists() and not LIVE.is_symlink():
        return {"status": "UNPUBLISHED", "version": None}
    raw = _file(LIVE, OFFICIAL)
    pointer = _decode(raw)
    manifest = _decode(_file(pointer["manifest"], OFFICIAL, pointer["sha256"]))
    _check(manifest.get("status") == "PUBLISHED" and type(manifest["usage"]) is dict
           and type(manifest["version"]) is str and manifest["version"], "invalid active release")
    _check(_file(LIVE, OFFICIAL) == raw, "publication changed")
    return manifest


def _identifier(value):
    return type(value) is str and value.isprintable() and bool(value) and value == value.strip()


def _allows_read(terms):
    """A positive flag never overrides an explicit denial or withdrawal."""
    return (terms.get("revoked", False) is False and terms.get("revoked_at") is None
            and terms.get("withdrawn_at") is None and terms.get("licensed", True) is True
            and terms.get("eligible", True) is True and terms.get("disposition", "grant") == "grant"
            and terms.get("status", "active") in ("active", "effective", "approved", "applicable"))


def _eligible(version, purpose):
    if (version.get("status") != "PUBLISHED" or not _identifier(version.get("version"))
            or type(version.get("usage")) is not dict):
        return False
    scope = version["usage"].get(purpose)
    if type(scope) is not dict or scope.get("eligible") is not True or not _allows_read(scope):
        return False
    views = scope.get("views")
    if type(views) is not list or not views or not all(map(_identifier, views)) or len(set(views)) != len(views):
        return False
    try:
        return date.fromisoformat(scope["start"]) <= date.fromisoformat(scope["end"])
    except (ValueError, TypeError, KeyError):
        return False


def release_status():
    """An eligible scope still requires independent readback before use."""
    current = _official()
    eligible = [u for u in USES if _eligible(current, u)]
    return dict(status=current["status"], version=current["version"], eligible=eligible,
                pending=[u for u in USES if u not in eligible], automatic_updates=False)


def inventory():
    """Check versioned metadata only. No market observations, raw archives or accounts."""
    guard.require_external_output(CENTER)
    admin = CENTER / "00_执行管理"
    rules = admin / RULESET
    hashes = {}

    def read(path, expected=None):
        body = _file(path, guard.ROOT, expected)
        hashes[str(path.relative_to(guard.ROOT))] = _sha(body)
        return body

    plan = read(rules / "版本清单.json")
    manifest = _decode(plan)
    bind = manifest["binding"]
    _check((bind["plan"], bind["snapshot"], bind["version"], bind["manual"]) ==
           ("V2.1", SNAPSHOT, RULESET, PLAN_SHA), "unexpected plan")
    read(admin / "八阶段实施计划.md", PLAN_SHA)
    _check(_sha((PROJECT / "tools/金融数据中心/执行手册.md").read_bytes()) == PLAN_SHA, "manual drift")
    for item in ("核验规则.json", "字段字典.json", "核验子任务表.csv"):
        read(rules / item, manifest["artifacts"][item])
    catalog = _decode(read(CENTER / "05_检索与数据接口/候选目录.json", bind["catalog"]))
    _check(catalog["sha256"] == bind["catalog_db"] and catalog["published"] is False, "catalog mismatch")
    frozen = _decode(read(admin / "冻结任务.json", bind["inventory"]))
    _check(frozen.keys() == catalog["manifests"].keys(), "table mismatch")
    license_path = rules / "许可核实/20261213-条款与账户证据.json"
    license_rec = _decode(read(license_path))
    _check(license_rec["plan"] == _sha(plan) and license_rec["snapshot"] == SNAPSHOT
           and license_rec["version"] == RULESET, "wrong license record")
    usage = _decode(read(CENTER / "03_数据质量核验" / SNAPSHOT / "Q21_usage.json"))
    _check(usage["catalog"] == bind["catalog_db"] and set(usage["purposes"]) == set(USES), "usage mismatch")
    paths = {}
    assets = []
    partitions = 0
    for table, target in frozen.items():
        path = CENTER / "02_标准化数据" / table / SNAPSHOT / "manifest.json"
        data = _decode(read(path, catalog["manifests"][table]))
        _check(data["table"] == table and data["version"] == target["version"] == SNAPSHOT, "table drift")
        partitions += len(data["files"])
        paths[table] = str(path)
        assets.append(dict(asset_id=table, kind="partition_manifest", version=SNAPSHOT,
                           count=len(data["files"]), source_id=target["id"], coverage="unverified",
                           license_ref=hashes[str(license_path.relative_to(guard.ROOT))]))
    _check(partitions == manifest["partitions"], "partition count")
    factor = _decode(read(rules / "因子输入/映射回读.json"))
    binding = factor["map"]
    _check(binding["version"] == RULESET, "factor map version")
    index = Path(binding["path"])
    _check(index.is_relative_to(rules / "因子输入"), "factor mapping path")
    read(index, binding["sha256"])
    registry = guard.ROOT / "因子历史库/规划与交接/2015-2025/指标与组件.csv"
    records = list(csv.DictReader(io.StringIO(read(registry, FACTOR_INDEX).decode("utf-8-sig"))))
    components = {(x["source_id"], x["component"]) for x in records}
    factors = {x["source_id"] for x in records}
    _check(len(factors) == factor["source_ids"] == 527 and
           len(records) == len(components) == factor["components"] == 578, "definition count")
    definitions = {(x["definition"], x["definition_sha256"]) for x in records}
    _check(len({path for path, _ in definitions}) == len(definitions) == 24, "definition conflicts")
    for n, (name, pin) in enumerate(sorted(definitions)):
        path = guard.ROOT / name
        _check((PROJECT / name).resolve(strict=True) == path, "different definition target")
        read(path, pin)
        key = f"definitions-{n}"
        paths[key] = str(path)
        assets.append(dict(asset_id=key, kind="definition", version=pin, coverage="not_applicable"))
    paths["components"] = str(registry)
    assets.append(dict(asset_id="components", kind="component_index", version=FACTOR_INDEX, count=len(records)))
    catalog_index = asset_catalog(assets, paths, lambda path: Path(path).is_file())
    _check(not catalog_index["gaps"], "catalog path drift")
    _check(read(rules / "版本清单.json") == plan, "plan changed")
    return dict(snapshot=SNAPSHOT, rules=RULESET, inventory_only=True, tables=len(frozen), partitions=partitions,
                factors=len(factors), components=len(components), definitions=len(definitions),
                coverage="not_verified", permission_verified=license_rec["contract_verified"] is True,
                usage_state=usage["status"], assets=catalog_index["assets"], hashes=hashes)


def _catalog_call(catalog, request):
    """Use official typed methods. Never pass an arbitrary view or SQL statement."""
    view = request["view"]
    params = request["selector"]
    handlers = {
        "security": ("security_id", "day"),
        "universe": ("day",),
        "prices": ("security_id", "start", "end", "basis"),
        "fundamentals": ("security_id", "day", "dimension"),
        "actions": ("security_id", "start", "end"),
        "holdings": ("investorid", "day"),
    }
    _check(view in handlers and set(params) == set(handlers[view]), "invalid query")
    reader = getattr(catalog, "get_" + view)
    return reader(purpose=request["purpose"], **params)


def _query_pin(item):
    from decimal import Decimal

    def scalar(v):
        if isinstance(v, (datetime, date)):
            return v.isoformat()
        if isinstance(v, Decimal) and v.is_finite():
            return str(v)
        raise ValueError("unsupported field type")

    return _sha(json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                           default=scalar, allow_nan=False).encode())


def delivery_terms(grant, read_at, *, receiver, reason):
    """Validate the outer read grant separately from the per-source licenses.

    Hosts may omit positive flags for a resolved grant. A negative decision,
    ambiguous extension or stale cached grant must never override a withdrawal.
    Pin the effective terms so both reads must see the same decision.
    """
    required = {"packet", "plan", "sources", "licenses", "expected_sha256",
                "projection_sha256", "valid_until"}
    if receiver == "02":
        required.add("purpose")
    optional = {"valid_from", "revoked", "revoked_at", "withdrawn_at",
                "disposition", "status", "licensed", "eligible"}
    _check(receiver in ("02", "03") and type(grant) is dict
           and required <= grant.keys() <= required | optional, reason)
    _check(_allows_read(grant), reason)
    now = _stamp(read_at)
    _check(("valid_from" not in grant or _stamp(grant["valid_from"]) <= now)
           and now < _stamp(grant["valid_until"]), reason)
    keys = optional | {"valid_until", "licenses"}
    return _query_pin({field: grant[field] for field in keys if field in grant})


def _expected_keys(grant, keys, params, start, end):
    raw = grant["expected_keys"]
    _check(type(raw) is list and raw, "missing independent key set")
    expected = set()
    for key in raw:
        _check(type(key) in (list, tuple) and len(key) == len(keys) and all(map(_identifier, key)),
               "invalid expected key")
        _check(start <= date.fromisoformat(key[1]) <= end and
               all(name not in params or str(params[name]) == value for name, value in zip(keys, key)),
               "expected key outside selector")
        _check(tuple(key) not in expected, "duplicate expected key")
        expected.add(tuple(key))
    return expected


def verify_query(catalog, request, *, approval_ref, resolve, now):
    """Read a single released slice. Host resolves signed-off scope independently.

    The receipt pins exact requested fields, a separate expected-key set, the
    approved fields' quality and a source-side digest. Returns only those fields.
    """
    if type(request) is not dict or set(request) != {"purpose", "view", "selector", "fields", "as_of", "mode"}:
        raise ValueError("query fields")
    _check(_identifier(approval_ref), "missing approval reference")
    original = request
    request = deepcopy(original)
    request_digest = _query_pin(request)
    purpose, view = request["purpose"], request["view"]
    _check(purpose in USES and request["mode"] in ("historical", "replay"), "invalid research use")
    now = _stamp(now)
    cutoff = _stamp(request["as_of"])
    _check(cutoff <= now, "future query")
    version = deepcopy(catalog.get_version())
    scope = deepcopy(catalog.check_eligibility(purpose))
    if (not _eligible(version, purpose) or type(scope) is not dict or scope.get("eligible") is not True
            or _query_pin(scope) != _query_pin(version["usage"][purpose]) or view not in scope["views"]):
        raise PermissionError("unreleased purpose or view")
    revision = version["version"]
    params = request["selector"]
    start = date.fromisoformat(params.get("day") or params["start"])
    end = date.fromisoformat(params.get("day") or params["end"])
    _check(date.fromisoformat(scope["start"]) <= start <= end <= date.fromisoformat(scope["end"]),
           "outside approved interval")
    decision_day = datetime.fromisoformat(cutoff).astimezone(ZoneInfo("America/New_York")).date()
    _check(end <= decision_day, "future observation")
    fields = request["fields"]
    _check(type(fields) is list and fields and all(map(_identifier, fields))
           and len(fields) == len(set(fields)), "invalid projection")
    grant = deepcopy(resolve(approval_ref))
    if (type(grant) is not dict or grant.get("request_sha256") != request_digest
            or grant.get("version") != revision or grant.get("purpose") != purpose
            or grant.get("licensed") is not True or not _identifier(grant.get("license_ref"))
            or not _allows_read(grant)
            or not _stamp(grant["valid_from"]) <= now < _stamp(grant["valid_until"])):
        raise PermissionError("missing, expired or mismatched license or acceptance")
    keys = grant["key_fields"]
    # Optional disambiguators are view-specific. A grant cannot promote a metric to a key.
    extra = {"actions": "event_id", "holdings": "investorid", "fundamentals": "dimension"}
    base = ["security_id", "observation_date"]
    _check((keys == base or (view in extra and keys == base + [extra[view]]))
           and not set(fields).intersection(keys), "unexpected identity keys")
    expected = _expected_keys(grant, keys, params, start, end)
    _check(type(grant.get("rows_sha256")) is str and re.fullmatch("[0-9a-f]{64}", grant["rows_sha256"]),
           "missing row digest")
    _check(_query_pin(original) == request_digest, "request changed before read")
    proof = _query_pin(grant)
    binding = _query_pin(version)
    reply = _catalog_call(catalog, request)
    _check(reply["purpose"] == purpose and reply["version"] == revision, "different release")
    records = {}
    for row in reply["rows"]:
        day = date.fromisoformat(str(row["observation_date"]))
        key = tuple(str(row[k]) for k in keys)
        _check(all(row[k] is not None and str(row[k]).strip() for k in keys)
               and key in expected and key not in records and start <= day <= end, "unexpected or duplicate key")
        _check(row["purpose"] == purpose and row["quality"] in ("VERIFIED", "CORRECTED_VERIFIED", "FILLED_VERIFIED")
               and all(row[k] == val for k, val in params.items() if k not in {"day", "start", "end"}),
               "unverified or unrelated row")
        _check(_stamp(row["published_at"]) <= _stamp(row["available_at"]) <= cutoff, "unavailable at cutoff")
        revised = row.get("revised_at")
        if revised is not None or row["quality"] != "VERIFIED":
            _check(revised is not None and _stamp(row["published_at"]) <= _stamp(revised)
                   <= _stamp(row["available_at"]), "unknown or backdated revision")
        if request["mode"] == "replay":
            _check(_stamp(row["available_at"]) <= _stamp(row["ingested_at"])
                   <= _stamp(row["processed_at"]) <= cutoff, "not in system at cutoff")
        for name in fields:
            grades = row["field_quality"][name]
            _check(type(grades) is list and grades and set(grades) <= {"A", "B"} and row[name] is not None,
                   "unresolved field")
        records[key] = {k: deepcopy(row[k]) for k in keys + fields}
    _check(records.keys() == expected, "incomplete coverage")
    rows = [records[k] for k in sorted(records)]
    _check(_query_pin(rows) == grant["rows_sha256"], "source readback mismatch")
    _check(_query_pin(catalog.get_version()) == binding and
           _query_pin(catalog.check_eligibility(purpose)) == _query_pin(scope) and
           _query_pin(resolve(approval_ref)) == proof and _query_pin(original) == request_digest,
           "release changed during read")
    return dict(version=revision, purpose=purpose, view=view, rows=rows, count=len(rows),
                approval_sha256=proof, release_sha256=binding, rows_sha256=grant["rows_sha256"])
