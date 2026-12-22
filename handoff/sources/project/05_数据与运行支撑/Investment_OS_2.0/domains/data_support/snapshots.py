"""D09-11..13. Pure, in-memory checks for one cross-section per snapshot.

The caller supplies a trusted plan (including the upstream records digest),
raw batch bytes, license registry and clock independently of the packet.
A packet is immutable canonical JSON. No grants, storage or publication.
"""
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _text(value):
    return type(value) is str and value.isprintable() and bool(value) and value == value.strip()


def _shape(obj, keys, reason):
    _require(type(obj) is dict and obj.keys() == set(keys.split()), reason)


def _time(value):
    _require(_text(value) and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", value
    ), "invalid_time")
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError("invalid_time") from exc


def _number(value):
    _require(_text(value) and re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", value),
             "invalid_decimal")
    return Decimal(value)


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def digest(value):
    """SHA-256 of a JSON value, using the control contract's canonical encoding."""
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _limits(rules):
    _shape(rules, "fields max_age_seconds", "invalid_rules")
    age = rules["max_age_seconds"]
    _require(type(age) is int and age >= 0 and age // 86400 <= timedelta.max.days, "invalid_age")
    fields = rules["fields"]
    _require(type(fields) is dict and fields, "missing_fields")
    limits = {}
    for name, rule in fields.items():
        _shape(rule, "unit currency min max", "invalid_field_rule")
        _require(all(map(_text, (name, rule["unit"], rule["currency"]))), "invalid_semantics")
        low, high = _number(rule["min"]), _number(rule["max"])
        _require(low <= high, "invalid_range")
        limits[name] = low, high
    return limits, timedelta(seconds=age)


def quality_report(rows, eligibility, *, rules, as_of, mode, purpose):
    """Check one row per security_id. Row locations are zero-based input positions."""
    cutoff = _time(as_of)
    _require(mode in ("historical", "replay") and _text(purpose), "invalid_use")
    limits, max_age = _limits(rules)
    _require(type(rows) is list and type(eligibility) is dict, "invalid_batch")
    groups = {"eligible": set(), "unknown": set(), "ineligible": set()}
    for key, state in eligibility.items():
        _require(_text(key) and _text(state) and state in groups, "invalid_eligibility")
        groups[state].add(key)

    issues = []
    positions = defaultdict(list)
    bad = set()

    def issue(code, key, indices, field=None):
        issues.append(dict(code=code, security_id=key, rows=indices, field=field))
        bad.add(key)

    for index, row in enumerate(rows):
        if type(row) is not dict or not _text(row.get("security_id")):
            issue("missing_key", None, [index])
            continue
        key = row["security_id"]
        positions[key].append(index)
        if key not in groups["eligible"]:
            issue(eligibility.get(key, "outside_universe"), key, [index])
        values = row.get("values")
        if type(values) is not dict:
            issue("invalid_values", key, [index])
            values = {}
        if values.keys() - limits.keys():
            issue("unexpected_field", key, [index])
        for name, (low, high) in limits.items():
            cell = values.get(name)
            if cell is None or (type(cell) is dict and cell.get("value") is None):
                issue("missing", key, [index], name)
                continue
            if type(cell) is not dict or cell.keys() != {"value", "unit", "currency"}:
                issue("invalid_cell", key, [index], name)
                continue
            for attr in ("unit", "currency"):
                if cell[attr] != rules["fields"][name][attr]:
                    issue(attr, key, [index], name)
            try:
                if not low <= _number(cell["value"]) <= high:
                    issue("out_of_range", key, [index], name)
            except ValueError:
                issue("invalid_decimal", key, [index], name)
        try:
            published, available, ingested = (
                _time(row.get(k)) for k in ("published_at", "available_at", "ingested_at"))
            processed = _time(row.get("processed_at")) if mode == "replay" or "processed_at" in row else None
        except ValueError:
            issue("unknown_time", key, [index])
            continue
        if published > available or ingested < published or (processed is not None and processed < ingested):
            issue("time_order", key, [index])
        if available > cutoff or (mode == "replay" and max(ingested, processed) > cutoff):
            issue("not_visible", key, [index])
        if cutoff - available > max_age:
            issue("stale", key, [index])

    for key, indices in positions.items():
        if len(indices) > 1:
            issue("duplicate_key", key, indices)
    eligible = groups["eligible"]
    covered = eligible.intersection(positions) - bad
    gaps = sorted(eligible - covered)
    unknown = sorted(groups["unknown"])
    restrictions = []
    if issues:
        restrictions.append("invalid_rows")
    if gaps:
        restrictions.append("coverage_gap")
    if unknown:
        restrictions.append("unresolved_eligibility")
    if not covered:
        restrictions.append("no_usable_rows")
    status = "unusable" if not covered else "partial" if restrictions else "complete"
    return dict(status=status, purpose=purpose, restrictions=restrictions, issues=issues,
                counts=dict(Counter(i["code"] for i in issues)), input_row_count=len(rows),
                eligible_count=len(eligible), covered_count=len(covered), gaps=gaps,
                missing_rows=sorted(eligible.difference(positions)), unknown=unknown,
                ineligible=sorted(groups["ineligible"]))


def _check_inputs(plan, sources, licenses, now, receiver):
    inputs = plan["inputs"]
    _require(type(inputs) is dict and inputs, "unreproducible:missing_inputs")
    _require(type(sources) is dict, "unreproducible:missing_sources")
    _require(type(licenses) is dict and _text(receiver), "license_unknown")
    fields = plan["rules"]["fields"].keys()
    for batch, ref in inputs.items():
        _shape(ref, "source_ref sha256 license_id", "unreproducible:invalid_reference")
        _require(all(map(_text, (batch, *ref.values()))), "unreproducible:invalid_reference")
        raw = sources.get(batch)
        _require(type(raw) is bytes, f"unreproducible:missing:{batch}")
        _require(hashlib.sha256(raw).hexdigest() == ref["sha256"], f"unreproducible:changed:{batch}")
        grant = licenses.get(ref["license_id"])
        _require(type(grant) is dict, "license_unknown")
        _shape(grant, "source_ref purpose fields receivers valid_from valid_until", "invalid_license")
        _require(grant["source_ref"] == ref["source_ref"] and grant["purpose"] == plan["purpose"]
                 and type(grant["fields"]) is list and all(map(_text, grant["fields"]))
                 and fields <= set(grant["fields"]) and type(grant["receivers"]) is list
                 and all(map(_text, grant["receivers"])) and {"05", receiver} <= set(grant["receivers"]),
                 "license_scope")
        _require(_time(grant["valid_from"]) <= now < _time(grant["valid_until"]), "license_expired")


def build_snapshot(rows, *, plan, sources, licenses, now, receiver="05"):
    """Check 05 and any specified receiver. Raise ValueError on unusable inputs.

    plan pins the output, transformations, per-row batch links, eligibility and
    versions. Only missing rows can be waived explicitly, never defective rows.
    """
    _shape(plan, "snapshot_id run_id source_ref as_of versions inputs records_digest "
           "eligibility mode purpose rules allow_gaps", "invalid_plan")
    _shape(plan["versions"], "dataset_commit code_commit config transform rule_version "
           "universe_version", "invalid_versions")
    _require(all(_text(plan[k]) for k in ("snapshot_id", "run_id", "source_ref"))
             and all(map(_text, plan["versions"].values())), "invalid_version_or_id")
    _require(type(plan["allow_gaps"]) is bool, "invalid_gap_policy")
    clock = _time(now)
    _require(_time(plan["as_of"]) <= clock, "future_cutoff")
    report = quality_report(rows, plan["eligibility"], rules=plan["rules"], as_of=plan["as_of"],
                            mode=plan["mode"], purpose=plan["purpose"])
    _require(not report["issues"] and report["covered_count"], "quality_failed")
    _require(not report["unknown"], "unresolved_eligibility")
    _require(plan["allow_gaps"] or report["status"] == "complete", "incomplete_coverage")
    _check_inputs(plan, sources, licenses, clock, receiver)
    used = set()
    for row in rows:
        extra = " processed_at" if "processed_at" in row else ""
        _shape(row, "security_id published_at available_at ingested_at batch_ids values" + extra, "invalid_row")
        ids = row["batch_ids"]
        _require(type(ids) is list and ids and all(map(_text, ids)) and len(ids) == len(set(ids))
                 and set(ids) <= plan["inputs"].keys(), "unreproducible:broken_link")
        used.update(ids)
        _require(_time(row["ingested_at"]) <= clock, "future_ingestion")
        if "processed_at" in row:
            _require(_time(row["processed_at"]) <= clock, "future_processing")
    _require(used == plan["inputs"].keys(), "unreproducible:unused_input")
    _require(digest(rows) == plan["records_digest"], "unreproducible:records_changed")
    clocks = ("available_at", "ingested_at", "processed_at") if plan["mode"] == "replay" else ("available_at",)
    visible_at = max((row[k] for row in rows for k in clocks), key=_time)
    data = dict(snapshot_id=plan["snapshot_id"], rule_version=plan["versions"]["rule_version"],
                records_digest=plan["records_digest"], available_at=visible_at)
    return _json(dict(schema_version="1.0.0", run_id=plan["run_id"], source_ref=plan["source_ref"],
                      as_of=plan["as_of"], data=data, plan=plan, quality=report, records=rows))


def receive_snapshot(packet, *, receiver, expected_sha256, plan, sources, licenses, now):
    """Rebuild from independent expectations. Refusals contain no records.

    expected_sha256 is the trusted SHA-256 of the entire UTF-8 packet. The
    returned receipt describes only this in-memory check, never real delivery.
    """
    receipt = dict(receiver=receiver, checked_at=now, accepted=False, scope="in_memory")
    try:
        _require(_text(receiver) and receiver != "05", "invalid_receiver")
        _require(type(packet) is str and hashlib.sha256(packet.encode()).hexdigest() == expected_sha256,
                 "packet_digest_mismatch")
        body = json.loads(packet)
        _require(type(body) is dict and "records" in body and "plan" in body, "invalid_packet")
        for key in ("snapshot_id", "versions", "rules", "mode", "as_of", "inputs", "purpose"):
            _require(body["plan"][key] == plan[key], f"mismatch:{key}")
        rebuilt = build_snapshot(body["records"], plan=plan, sources=sources,
                                 licenses=licenses, now=now, receiver=receiver)
        _require(rebuilt == packet, "snapshot_mismatch")
    except (json.JSONDecodeError, UnicodeError, KeyError, TypeError, AttributeError,
            OverflowError, RecursionError):
        return dict(receipt, reason="invalid_packet_or_context")
    except ValueError as exc:
        return dict(receipt, reason=str(exc))
    return dict(receipt, accepted=True, reason="verified", sha256=expected_sha256,
                snapshot_id=plan["snapshot_id"], run_id=plan["run_id"], as_of=plan["as_of"],
                source_ref=plan["source_ref"], versions=dict(plan["versions"]), packet=packet)


def trace_score(packet, security_id):
    """Look up a score in an already checked packet. This is not a verifier."""
    body = json.loads(packet)
    plan = body["plan"]
    for row in body["records"]:
        if row["security_id"] == security_id and "score" in row["values"]:
            return dict(snapshot_id=plan["snapshot_id"], run_id=plan["run_id"],
                        records_digest=plan["records_digest"], versions=plan["versions"],
                        inputs={k: plan["inputs"][k] for k in row["batch_ids"]},
                        score=row["values"]["score"])
    raise KeyError(security_id)
