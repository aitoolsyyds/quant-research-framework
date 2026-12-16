"""Versioned research annotations for 01. The caller owns SQLite and its transaction.

Source references carry source, version and locator. Evidence also has available_at,
optional read_at, and optional fact_id (the upstream identity of a shared fact).
recorded_at is supplied by the trusted caller, never taken from an uploaded rule.
"""

import ast
from collections import defaultdict
from decimal import Decimal
import json
import operator
import re
import sqlite3

from domains.control.contracts import digest
from domains.control.tasks import _stamp
from domains.investment.policy import checked_reference


_KINDS = ("view", "classification", "rule", "journal")
_RULE_FIELDS = ("scope", "trigger", "holding", "exit", "costs", "exception")
_LABELS = dict(zip(("适用范围", "触发", "持有", "退出", "成本", "异常"), _RULE_FIELDS))
_LABELS.update({field: field for field in _RULE_FIELDS})
_OPERATORS = {"<": operator.lt, "<=": operator.le, "==": operator.eq, "!=": operator.ne,
              ">=": operator.ge, ">": operator.gt}
_OPERATOR_ALIASES = {"≤": "<=", "≥": ">=", "＝": "==", "=": "==", "≠": "!="}
_NUMBER = r"-?[0-9]+(?:\.[0-9]+)?"
_FIELD = r"[^\W\d]\w*(?:\.[^\W\d]\w*)*"
_UNIT = r"(?:[A-Za-z][A-Za-z0-9_]*|%|1|[\u4e00-\u9fff]+)"
_COMPARISON = re.compile(
    rf"\s*(?P<field>{_FIELD})\s*(?P<operator><=|>=|==|!=|≤|≥|≠|＝|<|>|=)"
    rf"\s*(?P<value>{_NUMBER})(?![eE][0-9])\s*(?P<unit>{_UNIT})?\s*"
)
_HARD = re.compile(r"不得|必须|禁止|严禁|不可|不能超过|\brequired\b|\bmust\b|\bshall\b", re.I)
_SOFT = re.compile(r"尽量|希望|优先|倾向|偏好|最好|建议|\bprefer\b|\bshould\b|if possible", re.I)
_ASSUMPTION = re.compile(r"暂且|暂按|暂定|假设|假定|试算|\bassum(?:e|ption)\b", re.I)
_UNCERTAIN = re.compile(r"[？?]|不确定|未定|待定|是否|或许|可能|也许|尚未|待确认|并非|不是|不必|无需|"
                        r"不再|不需要|不希望|不建议|不禁止|(?:不|未|没有)要求|"
                        r"\b(?:not|maybe|whether)\b", re.I)


def install(db: sqlite3.Connection) -> None:
    """Create the module table without committing an existing transaction."""
    db.execute("""CREATE TABLE IF NOT EXISTS inv_views_records (
        kind TEXT NOT NULL, record_id TEXT NOT NULL, version INTEGER NOT NULL,
        available_at TEXT NOT NULL, recorded_at TEXT NOT NULL, payload TEXT NOT NULL,
        PRIMARY KEY (kind, record_id, version)
    )""")


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} requires nonempty text")
    return value


def _ref(ref):
    if not isinstance(ref, dict) or not {"source", "version", "locator"} <= ref.keys():
        raise ValueError("reference requires source, version and locator")
    return {field: _text(ref[field], field) for field in ("source", "version", "locator")}


def _evidence(refs):
    result = []
    for ref in refs:
        reference = _ref(ref)
        reference["available_at"] = _stamp(ref.get("available_at"))
        reference["read_at"] = _stamp(ref["read_at"]) if ref.get("read_at") is not None else None
        if ref.get("fact_id") is not None:
            reference["fact_id"] = _text(ref["fact_id"], "fact_id")
        result.append(reference)
    return result


def _mode(mode):
    if mode not in ("research", "replay"):
        raise ValueError("mode must be research or replay")
    return mode


def _visible(data, cutoff, mode):
    if data["available_at"] > cutoff:
        return False
    return mode == "research" or (data["read_at"] is not None and data["read_at"] <= cutoff)


def _checks(kind, record_id, version=None):
    if kind not in _KINDS:
        raise ValueError("unknown record kind")
    _text(record_id, "record_id")
    if version is not None and (type(version) is not int or not 1 <= version <= 2**63 - 1):
        raise ValueError("version must be a positive SQLite integer")


def _record(row):
    kind, record_id, version, available_at, recorded_at, payload = row
    return {**json.loads(payload), "kind": kind, "record_id": record_id, "version": version,
            "available_at": available_at, "recorded_at": recorded_at}


def _append(db, kind, record_id, version, data, available_at, recorded_at):
    _checks(kind, record_id, version)
    available_at, recorded_at = _stamp(available_at), _stamp(recorded_at)
    payload = json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=True)
    entry = (kind, record_id, version, available_at, recorded_at, payload)
    previous = db.execute(
        "SELECT kind, record_id, version, available_at, recorded_at, payload "
        "FROM inv_views_records WHERE kind = ? AND record_id = ? AND version = ?",
        (kind, record_id, version),
    ).fetchone()
    if previous is not None:
        if tuple(previous) != entry:
            raise ValueError("record version already has different content")
        return _record(previous)
    head = db.execute(
        "SELECT version, available_at, recorded_at FROM inv_views_records "
        "WHERE kind = ? AND record_id = ? ORDER BY version DESC LIMIT 1",
        (kind, record_id),
    ).fetchone()
    if version != (head[0] + 1 if head else 1):
        raise ValueError("version must follow the current record")
    if head and (available_at < head[1] or recorded_at < head[2]):
        raise ValueError("revision clocks cannot move backwards")
    db.execute("INSERT INTO inv_views_records VALUES (?, ?, ?, ?, ?, ?)", entry)
    return _record(entry)


def _as_of(db, kind, record_id, cutoff, mode, citations=None, *, latest=False, instrument=None):
    order = "recorded_at, rowid" if kind == "journal" else "record_id, version"
    rows = db.execute(
        "SELECT kind, record_id, version, available_at, recorded_at, payload "
        "FROM inv_views_records WHERE kind = ? AND (? IS NULL OR record_id = ?) AND available_at <= ? "
        f"AND (? = 'research' OR recorded_at <= ?) ORDER BY {order}",
        (kind, record_id, record_id, cutoff, mode, cutoff),
    )
    records = [_record(row) for row in rows]
    if latest:
        records = list({row["record_id"]: row for row in records}.values())
    if instrument is not None:
        records = [row for row in records if row["instrument_id"] == instrument]
    return [_view_at(record, cutoff, mode, db, citations) for record in records] if kind == "view" else records


def history(db, kind, record_id, *, cutoff, mode="research", citations=None):
    """Read all visible revisions at cutoff. Replay also requires local registration."""
    _checks(kind, record_id)
    return _as_of(db, kind, record_id, _stamp(cutoff), _mode(mode), citations)


def views_for_instrument(db, instrument_id, *, cutoff, mode="research", citations=None):
    """Return the latest visible revision of each opinion for a permanent security ID."""
    _text(instrument_id, "instrument_id")
    return _as_of(db, "view", None, _stamp(cutoff), _mode(mode), citations,
                  latest=True, instrument=instrument_id)


def journal_timeline(db, *, cutoff, mode="replay"):
    """Read decisions, backfills and corrections in registration order."""
    return _as_of(db, "journal", None, _stamp(cutoff), _mode(mode))


def register_view(db, view_id, version, *, instrument_id, direction, source, original,
                  available_at, recorded_at, horizon=None, expires_at=None, reason=None,
                  evidence=(), uncertainty=None):
    """Register an opinion under its own ID, even when other opinions disagree."""
    if direction not in ("bullish", "bearish", "neutral"):
        raise ValueError("direction must be bullish, bearish or neutral")
    if expires_at is not None:
        expires_at = _stamp(expires_at)
        if expires_at <= _stamp(available_at):
            raise ValueError("expiry must follow availability")
    data = {"instrument_id": _text(instrument_id, "instrument_id"),
            "direction": direction, "original": _text(original, "original"),
            "source": _ref(source), "horizon": horizon, "expires_at": expires_at,
            "reason": reason, "evidence": _evidence(evidence), "uncertainty": uncertainty}
    for field in ("horizon", "reason", "uncertainty"):
        if data[field] is not None and not isinstance(data[field], str):
            raise ValueError(f"{field} must be text")
    record = _append(db, "view", view_id, version, data, available_at, recorded_at)
    return _view_at(record, record["recorded_at"], "replay")


def _indexed(ref):
    # Earlier manually linked receipts have a direct locator or an intake digest.
    return (ref["source"].startswith("intake/") or ref["locator"].startswith(
            ("urn:evidence:", "https://arxiv.org/pdf/"))
            or bool(re.fullmatch("[0-9a-f]{64}", ref.get("fact_id", ""))))


def _view_at(record, cutoff, mode, db=None, citations=None):
    refs, unverified = [], False
    current = (record["recorded_at"] <= cutoff and not record.get("withdrawn")
               and (not record["expires_at"] or record["expires_at"] > cutoff))
    for ref in record["evidence"]:
        if _indexed(ref):
            # Never expose the stored binding itself or treat it as a fresh grant.
            verified = (citations.resolve(db, record, ref, cutoff)
                        if citations is not None and current and _visible(ref, cutoff, mode) else None)
            if verified is None:
                unverified = True
            else:
                refs.append(verified)
        elif _visible(ref, cutoff, mode):
            refs.append(ref)
    record = {**record, "evidence": refs}
    missing = [field for field in ("horizon", "expires_at", "reason", "evidence", "uncertainty")
               if not record.get(field) or (isinstance(record[field], str) and not record[field].strip())]
    status = "missing_fields" if missing else "active"
    if record["available_at"] > cutoff:
        status = "pending"
    elif record.get("withdrawn"):
        status = "withdrawn"
    elif record["expires_at"] is not None and record["expires_at"] <= cutoff:
        status = "expired"
    elif unverified:
        status = "evidence_unverified"
    return {**record, "status": status, "missing_fields": missing}


def withdraw_view(db, view_id, version, *, source, reason, available_at, recorded_at):
    """Append a withdrawal, preserving the original opinion and its source."""
    _checks("view", view_id, version)
    if type(version) is not int or version < 2:
        raise ValueError("withdrawal requires a previous view")
    prior = db.execute("SELECT payload FROM inv_views_records "
                       "WHERE kind = 'view' AND record_id = ? AND version = ?",
                       (view_id, version - 1)).fetchone()
    if prior is None:
        raise ValueError("withdrawal requires a previous view")
    data = {**json.loads(prior[0]), "withdrawn": True, "withdrawal_source": _ref(source),
            "withdrawal_reason": _text(reason, "reason")}
    record = _append(db, "view", view_id, version, data, available_at, recorded_at)
    return _view_at(record, record["recorded_at"], "replay")


def classify_statement(db, statement_id, version, *, original, source, context, scope,
                       available_at, recorded_at, policy_ref=None):
    """Classify explicit wording. A classification is not a policy activation."""
    original = _text(original, "original")
    scope = _text(scope, "scope")
    matches = {kind: list(dict.fromkeys(match.group() for match in pattern.finditer(original)))
               for kind, pattern in (("constraint", _HARD), ("preference", _SOFT),
                                     ("assumption", _ASSUMPTION))}
    categories = [kind for kind, cues in matches.items() if cues]
    # Quoted, negated or conditional requirements need interpretation.
    uncertain = _UNCERTAIN.search(original) or (matches["constraint"] and
                re.search(r"如果|假如|除非|若|引用|[“”‘’\"'「」『』]|\b(?:if|unless)\b", original, re.I))
    if len(categories) != 1 or uncertain:
        category = "needs_confirmation"
        reason = "ambiguous_or_missing_intent"
        questions = ["请在此适用范围确认原句属于强制约束、可权衡偏好还是临时假设。"]
    else:
        category, = categories
        reason = "explicit_wording"
        questions = []
    linked = None
    if policy_ref is not None:
        _ref(policy_ref)
        linked = checked_reference(db, policy_ref, as_of=available_at, read_at=recorded_at,
                                   require_current=True)
        if linked is None:
            category, reason = "needs_confirmation", "unverified_policy"
            questions.append("请核对这句话适用的有效政策版本。")
    data = {"original": original, "source": _ref(source), "context": _text(context, "context"),
            "scope": scope, "policy_ref": _ref(linked) if linked else None,
            "category": category, "reason": reason, "matched_cues": matches, "questions": questions}
    return _append(db, "classification", statement_id, version, data, available_at, recorded_at)


def _decimal_text(value):
    if not isinstance(value, str) or not re.fullmatch(_NUMBER, value):
        raise ValueError("value must be a fixed-point decimal string")
    text = format(Decimal(value), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text == "-0" else text


def _condition(value):
    if isinstance(value, str):
        match = _COMPARISON.fullmatch(value)
        if not match:
            raise ValueError("expected one observable comparison")
        value = match.groupdict()
        value["unit"] = value["unit"] or "1"
    if not isinstance(value, dict) or value.keys() != {"field", "operator", "value", "unit"}:
        raise ValueError("comparison requires field, operator, value and unit")
    field, op, unit = value["field"], value["operator"], value["unit"]
    if not all(isinstance(part, str) for part in (field, op, unit)):
        raise ValueError("field, operator and unit must be strings")
    op = _OPERATOR_ALIASES.get(op, op)
    if not re.fullmatch(_FIELD, field) or op not in _OPERATORS or not re.fullmatch(_UNIT, unit):
        raise ValueError("invalid comparator field, operator or unit")
    return {"field": field, "operator": op, "value": _decimal_text(value["value"]), "unit": unit}


def _literal_dict(node):
    """Read string-key dictionaries with string leaves, recording duplicate keys as errors."""
    if not isinstance(node, ast.Dict):
        raise ValueError("expected a literal dictionary")
    result = {}
    for key, value in zip(node.keys, node.values):
        if not isinstance(key, ast.Constant) or type(key.value) is not str or key.value in result:
            raise ValueError("code fields must be unique literal strings")
        if isinstance(value, ast.Constant) and type(value.value) is str:
            result[key.value] = value.value
        else:
            result[key.value] = _literal_dict(value)
    return result


def _rule_items(format_, original):
    """Yield (label, value, location, excerpt). Locations are one-based."""
    if format_ == "form":
        if not isinstance(original, dict):
            raise ValueError("form requires a mapping")
        for key, value in original.items():
            yield key, value, {"field": key}, value
        return

    source = _text(original, "original")
    if format_ == "code":
        tree = ast.parse(source)
        if len(tree.body) != 1:
            raise ValueError("expected a single rule literal")
        statement, = tree.body
        if isinstance(statement, ast.Expr):
            node = statement.value
        elif (isinstance(statement, ast.Assign) and len(statement.targets) == 1
              and isinstance(statement.targets[0], ast.Name) and statement.targets[0].id == "rule"):
            node = statement.value
        else:
            raise ValueError("expected a dictionary literal or a literal assignment to rule")
        fields = _literal_dict(node)
        for key, value in zip(node.keys, node.values):
            start, end = key.lineno, value.end_lineno
            yield key.value, fields[key.value], {"line": start, "end_line": end, "field": key.value}, \
                "\n".join(source.splitlines()[start - 1:end])
        return

    heading = None
    for line_no, line in enumerate(source.splitlines(), 1):
        stripped = re.sub(r"^\s*[-*]\s+", "", line.strip())
        if not stripped:
            continue
        if format_ == "document" and stripped.startswith("#"):
            if heading:
                yield heading[0], "", {"line": heading[1]}, heading[2]
            label = stripped.lstrip("#").strip()
            heading = (label, line_no, line) if label in _LABELS else None
            if not heading:
                yield None, stripped, {"line": line_no}, line
            continue
        if heading:
            yield heading[0], stripped, {"line": heading[1], "end_line": line_no}, heading[2] + "\n" + line
            heading = None
            continue
        pair = re.match(r"([^:：]+)[:：]\s*(.*)", stripped)
        label, value = pair.groups() if pair else (("trigger", stripped) if format_ == "formula"
                                                    else (None, stripped))
        yield label.strip() if label else None, value, {"line": line_no}, line
    if heading:
        yield heading[0], "", {"line": heading[1]}, heading[2]


def parse_rule(format_, original):
    """Parse a form, labeled text, simple formulas, literal code or Markdown text.

    Non-scope values are one field/operator/decimal/unit comparison per section.
    Unrecognized text and conflicting definitions are preserved for clarification.
    """
    if format_ not in ("form", "text", "formula", "code", "document"):
        raise ValueError("unknown rule format")
    # Preserve raw JSON form values, while rejecting binary floating point and non-JSON values.
    if format_ == "form":
        def validate(value):
            if isinstance(value, dict) and all(isinstance(key, str) for key in value):
                for part in value.values():
                    validate(part)
            elif value is not None and type(value) not in (str, int, bool):
                raise ValueError("form requires JSON fields with decimal quantities as text")
        validate(original)
    raw = json.loads(json.dumps(original, ensure_ascii=False, allow_nan=False))
    fields = dict.fromkeys(_RULE_FIELDS)
    locations = {field: [] for field in _RULE_FIELDS}
    unparsed, differences = [], []
    try:
        items = list(_rule_items(format_, raw))
    except (SyntaxError, RecursionError, ValueError) as error:
        items = []
        unparsed.append({"field": None, "location": {"line": getattr(error, "lineno", None)},
                         "original": raw, "reason": "unparsed_input"})
    seen = defaultdict(list)
    for label, value, location, excerpt in items:
        field = _LABELS.get(label)
        item = {"field": field, "location": location, "original": excerpt}
        if field is None:
            unparsed.append({**item, "reason": "unknown_section"})
            continue
        locations[field].append(location)
        try:
            parsed = _text(value, field).strip() if field == "scope" else _condition(value)
        except ValueError:
            unparsed.append({**item, "reason": "needs_observable_condition" if field != "scope"
                             else "missing_scope"})
            seen[field].append((None, item))
            continue
        seen[field].append((parsed, item))
        if label != field or parsed != value:
            differences.append({**item, "parsed": parsed})

    for field, entries in seen.items():
        values = [value for value, _ in entries]
        if any(value != values[0] for value in values):
            unparsed.extend({**item, "reason": "conflicting_definitions"} for _, item in entries)
        else:
            fields[field] = values[0]
    missing = [field for field, value in fields.items() if value is None]
    requirements = [{"section": field, "field": value["field"], "unit": value["unit"]}
                    for field, value in fields.items() if field != "scope" and value is not None]
    test_requirements = [{"section": requirement["section"],
                          "cases": ["below", "equal", "above", "missing", "unit_mismatch"]}
                         for requirement in requirements]
    return {"format": format_, "original": raw, "fields": fields, "locations": locations,
            "conversion_differences": differences, "unparsed": unparsed, "required_data": requirements,
            "test_requirements": test_requirements, "undetermined": missing,
            "status": "needs_detail" if missing or unparsed else "draft"}


def record_ref(record):
    """Pin a stored classification or rule, including its two clocks and source."""
    if record["kind"] not in ("classification", "rule"):
        raise ValueError("expected a classification or rule")
    return dict(record_id=record["record_id"], version=record["version"], sha256=digest(record))


def _current_record(db, kind, ref, at):
    if (not isinstance(ref, dict) or set(ref) != {"record_id", "version", "sha256"}
            or type(ref["version"]) is not int):
        raise ValueError("invalid record reference")
    _checks(kind, ref["record_id"], ref["version"])
    records = _as_of(db, kind, ref["record_id"], _stamp(at), "replay", latest=True)
    if not records or record_ref(records[0]) != ref:
        raise ValueError("missing or superseded " + kind)
    return records[0]


def classification_at(db, ref, *, cutoff):
    """Only a pinned, unambiguous statement tied to the confirmed policy is usable."""
    label = _current_record(db, "classification", ref, cutoff)
    if label["category"] not in ("constraint", "preference", "assumption") or label["questions"]:
        raise ValueError("unresolved classification")
    policy = label["policy_ref"]
    if (not policy or not policy["source"].startswith("policy/")
            or checked_reference(db, policy, as_of=cutoff, read_at=cutoff) != policy):
        raise ValueError("unverified classification policy")
    return label


def _previous_rule(db, key, version):
    _checks("rule", key, version)
    if version is None:
        raise ValueError("rule version required")
    if version == 1:
        return None
    row = db.execute("SELECT kind,record_id,version,available_at,recorded_at,payload "
                     "FROM inv_views_records WHERE kind='rule' AND record_id=? AND version=?",
                     (key, version - 1)).fetchone()
    if not row:
        raise ValueError("missing preceding rule")
    return _record(row)


def register_rule(db, rule_id, version, *, format_, original, source, available_at, recorded_at,
                  classification_ref=None, path=None):
    """Keep unlinked imports as drafts. Only pinned rules can enter a local proposal."""
    prior = _previous_rule(db, rule_id, version)
    # SQLite stores the JSON with sorted keys. Preserve a stable order for
    # the per-field transformation notes when reopening a pinned form.
    if classification_ref is not None and format_ == "form" and isinstance(original, dict):
        original = dict(sorted(original.items()))
    data = {**parse_rule(format_, original), "source": _ref(source)}
    if classification_ref is None and path is None:
        if prior and "classification_ref" in prior:
            raise ValueError("cannot remove rule binding")
        return _append(db, "rule", rule_id, version, data, available_at, recorded_at)
    at, saved = _stamp(available_at), _stamp(recorded_at)
    if not db.in_transaction or at > saved or path not in ("value", "short_term"):
        raise ValueError("caller transaction, visible time and rule path required")
    db.execute("SAVEPOINT bind_rule")
    try:
        label = classification_at(db, classification_ref, cutoff=at)
        if label["scope"] != data["fields"]["scope"]:
            raise ValueError("rule scope differs from statement")
        if prior and "classification_ref" in prior and (
                prior["path"] != path or prior["policy_ref"]["source"] != label["policy_ref"]["source"]):
            raise ValueError("rule belongs to a different path or portfolio")
        data.update(classification_ref=record_ref(label), category=label["category"], path=path,
                    policy_ref=label["policy_ref"])
        result = _append(db, "rule", rule_id, version, data, at, saved)
        if classification_at(db, classification_ref, cutoff=saved) != label:
            raise ValueError("classification changed during registration")
        _current_record(db, "rule", record_ref(result), saved)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK TO bind_rule")
            db.execute("RELEASE bind_rule")
        raise
    db.execute("RELEASE bind_rule")
    return result


def withdraw_rule(db, rule_id, version, *, source, reason, available_at, recorded_at):
    previous = _previous_rule(db, rule_id, version)
    if not previous or previous["status"] == "withdrawn" or _stamp(available_at) > _stamp(recorded_at):
        raise ValueError("expected a preceding rule and valid withdrawal time")
    data = {k: v for k, v in previous.items() if k not in (
        "kind", "record_id", "version", "available_at", "recorded_at")}
    data.update(status="withdrawn", withdrawal_source=_ref(source), withdrawal_reason=_text(reason, "reason"))
    return _append(db, "rule", rule_id, version, data, available_at, recorded_at)


def rule_at(db, ref, *, cutoff):
    """Resolve the latest visible rule and the exact intent under which it was drafted."""
    rule = _current_record(db, "rule", ref, cutoff)
    if rule["status"] != "draft" or not rule.get("classification_ref"):
        raise ValueError("withdrawn, incomplete or unbound rule")
    parsed = parse_rule(rule["format"], rule["original"])
    if any(rule.get(k) != value for k, value in parsed.items()):
        raise ValueError("rule no longer agrees with its original text")
    label = classification_at(db, rule["classification_ref"], cutoff=cutoff)
    if (label["policy_ref"] != rule["policy_ref"] or label["scope"] != rule["fields"]["scope"]
            or label["category"] != rule["category"]):
        raise ValueError("rule context changed")
    return rule


def _proposed_pair(db, refs, cutoff, policy):
    if not isinstance(refs, (tuple, list)) or len(refs) != 2 or not policy:
        raise ValueError("two rule references and a policy required")
    rules = [rule_at(db, ref, cutoff=cutoff) for ref in refs]
    if ({row["path"] for row in rules} != {"value", "short_term"}
            or len({row["fields"]["scope"] for row in rules}) != 1
            or any(row["policy_ref"] != policy for row in rules)):
        raise ValueError("different rule path, scope or policy")
    return [dict(path=r["path"], strategy_id=r["record_id"], source="rule/" + r["record_id"],
                 version=digest(r), locator=str(r["version"]), available_at=r["available_at"],
                 read_at=r["recorded_at"], rule_ref=record_ref(r), classification_ref=r["classification_ref"],
                 category=r["category"], scope=r["fields"]["scope"], signals=[]) for r in rules]


def _requires_rule_binding(db, policy, cutoff, strategies):
    if any("rule_ref" in s or str(s.get("source", "")).startswith("rule/") for s in strategies):
        return True
    if not policy or not policy["source"].startswith("policy/"):
        return False
    raw_ids = {s["strategy_id"] for s in strategies}
    return any(r["record_id"] in raw_ids or not r.get("policy_ref")
               or r["policy_ref"]["source"] == policy["source"]
               for r in _as_of(db, "rule", None, cutoff, "replay", latest=True))


def compare_rule(db, rule_id, section, observation, *, cutoff, mode="research"):
    """Evaluate one draft predicate on a supplied observation. No rule is adopted here."""
    if section not in _RULE_FIELDS[1:]:
        raise ValueError("unknown comparison section")
    cutoff = _stamp(cutoff)
    versions = history(db, "rule", rule_id, cutoff=cutoff, mode=mode)
    if mode == "research" and any("classification_ref" in r for r in versions):
        # A future local correction cannot retroactively hide a known draft.
        versions = [r for r in versions if r["recorded_at"] <= cutoff]
    if not versions:
        return {"status": "no_visible_rule", "matched": None}
    rule = versions[-1]
    condition = rule["fields"][section]
    result = {"rule_id": rule_id, "version": rule["version"], "section": section,
              "condition": condition, "matched": None}
    if rule["status"] == "withdrawn":
        return {**result, "status": "withdrawn"}
    if rule["status"] != "draft":
        return {**result, "status": "needs_detail"}
    if "classification_ref" in rule:
        try:
            rule_at(db, record_ref(rule), cutoff=cutoff)
        except ValueError:
            return {**result, "status": "unverified_rule"}
    if not isinstance(observation, dict) or observation.get("field") != condition["field"]:
        return {**result, "status": "missing_observation"}
    if not observation.get("available_at"):
        return {**result, "status": "missing_observation_time"}
    clocks = {"available_at": _stamp(observation["available_at"]),
              "read_at": _stamp(observation["read_at"]) if observation.get("read_at") else None}
    if not _visible(clocks, cutoff, mode):
        return {**result, "status": "observation_not_visible"}
    if observation.get("unit") != condition["unit"]:
        return {**result, "status": "unit_mismatch"}
    observed = _decimal_text(observation["value"]) if observation.get("value") is not None else None
    if observed is None:
        return {**result, "status": "missing_observation"}
    matched = _OPERATORS[condition["operator"]](Decimal(observed), Decimal(condition["value"]))
    return {**result, "status": "compared", "matched": matched, "observed": observed, **clocks}


def _track_contribution(directions, facts, instrument, direction, evidence, identity):
    if direction not in ("bullish", "bearish", "neutral"):
        raise ValueError("invalid contributor direction")
    if direction != "neutral":
        directions[instrument].append({"direction": direction, "contributor": identity})
    for ref in evidence:
        if "fact_id" in ref:
            facts[("fact", ref["fact_id"])].add(identity)
        facts[("source", ref["source"], ref["version"], ref["locator"])].add(identity)


def fusion_handoff(db, view_ids, *, cutoff, mode="research", strategies=(), method=None,
                   policy_ref=None, policy_exclusions=(), citations=None, rule_refs=None):
    """S01-10 research handoff. D11 exposes a fixed experiment proposal for 02."""
    cutoff = _stamp(cutoff)
    _mode(mode)
    if isinstance(view_ids, (str, bytes)) or isinstance(policy_exclusions, (str, bytes)):
        raise ValueError("expected collections of view IDs and policy exclusions")
    views, excluded = [], []
    for view_id in dict.fromkeys(view_ids):
        _checks("view", view_id)
        revisions = _as_of(db, "view", view_id, cutoff, mode, citations, latest=True)
        if revisions and revisions[-1]["status"] == "active":
            views.append(revisions[-1])
        else:
            excluded.append({"view_id": view_id, "reason": revisions[-1]["status"]
                             if revisions else "no_visible_view"})

    directions = defaultdict(list)
    facts = defaultdict(set)
    contributions = []
    for view in views:
        view_key = (view["record_id"], view["version"])
        contributions.append({"view_id": view_key[0], "version": view_key[1],
                              "instrument_id": view["instrument_id"], "direction": view["direction"],
                              "horizon": view["horizon"], "evidence": view["evidence"]})
        _track_contribution(directions, facts, view["instrument_id"], view["direction"],
                            view["evidence"], ("view", view_key[0], str(view_key[1])))
    policy = _ref(policy_ref) if policy_ref is not None else None
    if policy:
        unread = (mode == "replay" and "read_at" in policy_ref
                  and (policy_ref["read_at"] is None or _stamp(policy_ref["read_at"]) > cutoff))
        linked = None if unread else checked_reference(db, policy_ref, as_of=cutoff, read_at=cutoff)
        policy = _ref(linked) if linked else None
    strategy_refs, suggestion = [], None
    incomplete_signals = False
    if method == "equal_long_short" and rule_refs is not None:
        if strategies:
            raise ValueError("cannot mix rule references and external strategies")
        try:
            strategy_refs = _proposed_pair(db, rule_refs, cutoff, policy)
        except ValueError:
            excluded.append({"reason": "unverified_rule_pair"})
    elif method == "equal_long_short":
        strategies = tuple(strategies)
        if _requires_rule_binding(db, policy, cutoff, strategies):
            excluded.append({"reason": "rule_references_required"})
            strategies = ()
        for strategy in strategies:
            path = strategy["path"]
            if path not in ("value", "short_term"):
                raise ValueError("D11 strategy path must be value or short_term")
            clocks = {"available_at": _stamp(strategy["available_at"]),
                      "read_at": _stamp(strategy["read_at"]) if strategy.get("read_at") else None}
            if not _visible(clocks, cutoff, mode):
                continue
            reference = {"path": path, "strategy_id": _text(strategy["strategy_id"], "strategy_id"),
                         **_ref(strategy), **clocks, "signals": []}
            identity = ("strategy", reference["strategy_id"], reference["version"])
            for signal in strategy.get("signals", ()):
                instrument = _text(signal["instrument_id"], "instrument_id")
                read_at = signal.get("read_at", clocks["read_at"])
                signal_clocks = {"available_at": _stamp(signal.get("available_at", clocks["available_at"])),
                                 "read_at": _stamp(read_at) if read_at is not None else None}
                evidence = _evidence(signal.get("evidence", ()))
                if (not _visible(signal_clocks, cutoff, mode)
                        or any(not _visible(ref, cutoff, mode) for ref in evidence)):
                    incomplete_signals = True
                    continue
                _track_contribution(directions, facts, instrument, signal["direction"], evidence, identity)
                reference["signals"].append({"instrument_id": instrument, "direction": signal["direction"],
                                             "evidence": evidence})
            strategy_refs.append(reference)

    conflicts = []
    excluded_instruments = {_text(instrument, "excluded_instrument") for instrument in policy_exclusions}
    for instrument, entries in directions.items():
        distinct = sorted({entry["direction"] for entry in entries})
        if len(distinct) > 1:
            conflicts.append({"instrument_id": instrument, "reason": "opposing_directions",
                              "directions": distinct, "constituents": entries})
        if instrument in excluded_instruments and "bullish" in distinct:
            conflicts.append({"instrument_id": instrument, "reason": "policy_exclusion",
                              "constituents": entries})
    duplicate_facts = [{"identity": fact, "constituents": sorted(members)}
                       for fact, members in facts.items() if len(members) > 1]
    if method is None:
        status = "method_unset"
    elif method != "equal_long_short":
        status = "method_unsupported"
    elif conflicts:
        status = "review_conflicts"
    elif not views:
        status = "no_eligible_views"
    elif (policy is None or incomplete_signals
          or sorted(ref["path"] for ref in strategy_refs) != ["short_term", "value"]
          or len({ref["strategy_id"] for ref in strategy_refs}) != 2):
        status = "missing_or_ambiguous_context"
    else:
        status = "experiment_suggestion"
        suggestion = {"path_shares": {"value": "0.50", "short_term": "0.50"},
                      "basis": "D11", "policy_check": "pending",
                      "review": ["standalone_strategy_validation", "overlap", "capital",
                                 "correlation", "industry", "turnover", "liquidity"]}
    return {"status": status, "suggestion": suggestion, "contributions": contributions, "conflicts": conflicts,
            "duplicate_facts": duplicate_facts, "excluded": excluded,
            "handoff": {"schema": "investment-views-research/1", "consumer": "02", "cutoff": cutoff,
                        "mode": mode, "views": views, "strategies": strategy_refs,
                        "policy_ref": policy, "method": method, "target_status": "NO_TARGET"}}


def append_journal(db, entry_id, version, *, decision_at, recorded_at, source, original,
                   system_opinion, user_decision, decision, evidence=(), intervention_reason=None,
                   no_trade_reason=None, review_questions=(), correction_reason=None, policy_ref=None):
    """Append a decision or an explicitly dated correction, with evidence as known then."""
    _checks("journal", entry_id, version)
    decided, recorded = _stamp(decision_at), _stamp(recorded_at)
    if recorded < decided:
        raise ValueError("a decision cannot be recorded before it occurs")
    if version > 1:
        _text(correction_reason, "correction_reason")
        prior = db.execute("SELECT payload, recorded_at FROM inv_views_records "
                           "WHERE kind = 'journal' AND record_id = ? AND version = ?",
                           (entry_id, version - 1)).fetchone()
        if prior is None or json.loads(prior[0])["decision_at"] != decided:
            raise ValueError("a correction must reference the same original decision time")
        if recorded <= prior[1]:
            raise ValueError("a correction needs a later recording time")
    elif correction_reason is not None:
        raise ValueError("a first journal entry has no prior version to correct")

    decision = _text(decision, "decision")
    user_decision = _text(user_decision, "user_decision")
    system_opinion = _text(system_opinion, "system_opinion")
    vetoed = user_decision.strip().casefold() == "veto"
    if vetoed and decision != "no_trade":
        raise ValueError("a user veto must record a no_trade outcome")
    if vetoed:
        _text(intervention_reason, "intervention_reason")
    if decision == "no_trade":
        _text(no_trade_reason, "no_trade_reason")
    for reason in (intervention_reason, no_trade_reason):
        if reason is not None:
            _text(reason, "reason")
    if isinstance(review_questions, str):
        raise ValueError("review_questions requires a sequence of questions")
    refs = _evidence(evidence)
    if any(ref["available_at"] > recorded or (ref["read_at"] is not None and ref["read_at"] > recorded)
           for ref in refs):
        raise ValueError("journal evidence cannot be dated after its recording")
    contemporaneous = [ref for ref in refs if _visible(ref, decided, "replay")]
    retrospective = [ref for ref in refs if ref not in contemporaneous]
    data = {"original": _text(original, "original"), "source": _ref(source), "decision_at": decided,
            "system_opinion": system_opinion, "user_decision": user_decision, "decision": decision,
            "vetoed": vetoed, "disagreement": vetoed or system_opinion != user_decision,
            "intervention_reason": intervention_reason, "no_trade_reason": no_trade_reason,
            "review_questions": [_text(question, "review_question") for question in review_questions],
            "evidence": contemporaneous, "retrospective_evidence": retrospective,
            "is_backfill": recorded > decided and version == 1, "is_correction": version > 1,
            "supersedes_version": version - 1 if version > 1 else None,
            "correction_reason": correction_reason}
    if policy_ref is not None:
        _ref(policy_ref)
        linked = checked_reference(db, policy_ref, as_of=decided, read_at=recorded)
        if not linked:
            raise ValueError("effective policy required at decision")
        data["policy_ref"] = _ref(linked)
    return _append(db, "journal", entry_id, version, data, recorded, recorded)
