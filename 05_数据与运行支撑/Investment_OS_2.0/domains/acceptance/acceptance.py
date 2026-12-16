"""D00-12. Read-only audit of one normalized decision and its closing report.

The host authenticates the run binding, original artifacts and independent
SHA-256 pins (canonical control.contracts JSON). Never build trusted from
the request. Each parent is {record_id, source_version, digest}. Stage pins
cover the whole row including its parents. Times are offset ISO instants.

The accounting slice is one USD security, one new reservation followed
only by fills up to the cut. Amounts are cents and positions are whole
shares by strategy. Only confirmed fills change ownership. The caller
supplies the complete slice, not a filtered extract of a larger account.

chain_status measures this check only. Optional reviews attest the four
levels separately for this run. Only the host can attest a real source,
the latest native decision revision and the independent business review.
This module neither issues authorizations nor reads any store.
"""
import hashlib
import json
import re
from copy import deepcopy
from datetime import datetime, timezone


_BINDING = ("schema_version run_id account_id position_id config_id config_version "
            "code_version instrument_id currency mode scope route").split()
_COMMON = set(_BINDING) | set("stage record_id source_ref source_version as_of available_at "
                              "status parents data".split())
_SIGNALS = {"quant": ("score",), "research": ("judgment",), "joint": ("score", "judgment")}
_LEVELS = ("design", "implementation", "technical", "business")
_STATES = ("passed", "partial", "failed", "unverified", "paused")
_CLOCK = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _text(value):
    _require(type(value) is str and value and value.strip() == value and value.isprintable(),
             "INVALID_TEXT")
    return value


def _time(value):
    _require(_CLOCK.fullmatch(_text(value)), "INVALID_TIME")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("INVALID_TIME") from exc


def _digest(value):
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        return hashlib.sha256(raw.encode()).hexdigest()
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("INVALID_JSON") from exc


def _fields(row, names):
    expected = set(names.split()) if isinstance(names, str) else set(names)
    _require(type(row) is dict, "INVALID_RECORD")
    _require(not row.keys() - expected, "UNEXPECTED_FIELDS")
    if expected - row.keys():
        raise KeyError(",".join(sorted(expected - row.keys())))


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_UNITS")
    return value


def _positions(values):
    _require(type(values) is dict and values, "POSITIONS_REQUIRED")
    for strategy, qty in values.items():
        _text(strategy)
        _units(qty)
    return values


def _dependencies(route):
    signals = _SIGNALS[route]
    return {"data": (), "policy": (), "opening": (),
            **{key: ("data", "policy") for key in signals},
            "target": (*signals, "opening", "policy"), "risk": ("target",),
            "order": ("risk",), "execution": ("order",), "ledger": ("execution",),
            "report": ("ledger",)}


def _index(rows, key, expected, issues):
    """Keep all distinct candidates. Exact retransmission is idempotent."""
    groups = {k: {} for k in expected}
    duplicates = []
    for i, row in enumerate(rows):
        try:
            _require(type(row) is dict and _text(row.get(key)) in groups, "UNEXPECTED_" + key.upper())
            name = row[key]
            checksum = _digest(row)
            if checksum in groups[name]:
                duplicates.append(name)
            else:
                groups[name][checksum] = row
        except ValueError as exc:
            issues.append(dict(stage=key, reason=str(exc), index=i, status="failed"))
    unique = {}
    for name, group in groups.items():
        if len(group) > 1:
            refs = [{"source_ref": row.get("source_ref"), "digest": checksum}
                    for checksum, row in group.items()]
            issues.append(dict(stage=name, reason="CONFLICTING_EVIDENCE", evidence=refs, status="failed"))
        elif group:
            unique[name] = next(iter(group.values()))
    return unique, duplicates


def _check_execution(row, nodes):
    data = row["data"]
    order = nodes["order"]
    target = nodes["target"]["data"]
    _fields(data, "order_id fills event_upper_seq")
    _require(data["order_id"] == order["record_id"], "ORDER_MISMATCH")
    _require(type(data["fills"]) is list, "INVALID_FILLS")
    upper = _units(data["event_upper_seq"])
    earliest = max(_time(target["earliest_execution_at"]), _time(order["available_at"]))
    latest = _time(target["valid_until"])
    prior_seq, prior_at = order["data"]["seq"], earliest
    ids, total = set(), 0
    for fill in data["fills"]:
        _fields(fill, "fill_id seq occurred_at status price_basis qty price_cents fee_cents")
        fid = _text(fill["fill_id"])
        _require(fid not in ids, "DUPLICATE_FILL")
        ids.add(fid)
        when = _time(fill["occurred_at"])
        _require(prior_at <= when <= _time(row["as_of"]) and when < latest, "FILL_TIME")
        _require(_units(fill["seq"], 1) == prior_seq + 1, "EVENT_SEQUENCE_GAP")
        prior_seq, prior_at = fill["seq"], when
        _require(fill["status"] == "confirmed" and fill["price_basis"] == "raw", "UNCONFIRMED_FILL")
        _units(fill["fee_cents"])
        _units(fill["price_cents"], 1)
        total += _units(fill["qty"], 1)
    _require(prior_seq == upper, "EVENT_CUTOFF")
    _require(total <= order["data"]["qty"], "OVERFILL")


def _check_ledger(row, nodes):
    book = row["data"]
    _fields(book, "positions cash_cents fees_cents mark_price_cents fill_ids event_upper_seq")
    opening, target = nodes["opening"]["data"], nodes["target"]["data"]
    execution = nodes["execution"]["data"]
    fills = execution["fills"]
    _require(_units(book["event_upper_seq"]) == execution["event_upper_seq"]
             and book["fill_ids"] == [f["fill_id"] for f in fills], "LEDGER_EVENTS")
    sign = 1 if nodes["order"]["data"]["side"] == "BUY" else -1
    fees = sum(f["fee_cents"] for f in fills)
    notional = sum(f["qty"] * f["price_cents"] for f in fills)
    _require(_units(book["fees_cents"]) == fees and _units(book["cash_cents"])
             == opening["cash_cents"] - sign * notional - fees, "CASH_OR_FEES")
    _units(book["mark_price_cents"], 1)
    before, after = opening["positions"], _positions(book["positions"])
    _require(before.keys() == after.keys(), "STRATEGY_MISMATCH")
    for key, qty in after.items():
        change = sign * (qty - before[key])
        demand = sign * (target["positions"][key] - before[key])
        _require(0 <= change <= max(demand, 0), "UNSUPPORTED_TRANSFER")
    _require(sum(after.values()) - sum(before.values()) == sign * sum(f["qty"] for f in fills),
             "POSITION_MISMATCH")


def _check_data(row, nodes):
    stage, data, at = row["stage"], row["data"], _time(row["as_of"])
    if stage == "data":
        _fields(data, "records_digest rule_version published_at read_at")
        _require(re.fullmatch("[0-9a-f]{64}", _text(data["records_digest"])), "INVALID_RAW_DIGEST")
        _text(data["rule_version"])
        _require(at <= _time(data["published_at"]) <= _time(row["available_at"])
                 <= _time(data["read_at"]), "SOURCE_TIME")
    elif stage == "policy":
        _fields(data, "status valid_until")
        _require(data["status"] == "effective" and row["source_version"] == row["config_version"]
                 and at < _time(data["valid_until"]), "POLICY_VERSION_OR_WINDOW")
    elif stage == "opening":
        _fields(data, "positions cash_cents event_upper_seq")
        _positions(data["positions"])
        _units(data["cash_cents"])
        _units(data["event_upper_seq"])
    elif stage in ("score", "judgment"):
        _require(_time(nodes["data"]["data"]["read_at"]) <= at, "DATA_NOT_READ")
        _require(_time(row["available_at"]) < _time(data["valid_until"]), "EXPIRED_SIGNAL")
        if stage == "score":
            _fields(data, "score valid_until")
            _require(re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", _text(data["score"])), "INVALID_SCORE")
        else:
            _fields(data, "decision valid_until")
            _require(data["decision"] in ("candidate", "watch", "abandon", "insufficient_evidence"),
                     "UNKNOWN_JUDGMENT")
    elif stage == "target":
        _fields(data, "positions target_qty earliest_execution_at valid_until")
        before = nodes["opening"]["data"]["positions"]
        desired = _positions(data["positions"])
        _require(before.keys() == desired.keys() and sum(desired.values()) == _units(data["target_qty"]),
                 "TARGET_MISMATCH")
        if "judgment" in nodes and any(desired[k] > before[k] for k in before):
            _require(nodes["judgment"]["data"]["decision"] == "candidate", "NOT_A_CANDIDATE")
        earliest, expiry = _time(data["earliest_execution_at"]), _time(data["valid_until"])
        _require(_time(row["available_at"]) < earliest < expiry, "EXECUTION_WINDOW")
        for key in ("policy", *_SIGNALS[row["route"]]):
            _require(expiry <= _time(nodes[key]["data"]["valid_until"]), "STALE_DEPENDENCY")
    elif stage == "risk":
        _fields(data, "target_id decision")
        _require(data["target_id"] == nodes["target"]["record_id"] and data["decision"] == "allow",
                 "RISK_NOT_CLEARED")
    elif stage == "order":
        _fields(data, "target_id side qty seq")
        _require(_units(data["seq"], 1) == nodes["opening"]["data"]["event_upper_seq"] + 1,
                 "EVENT_SEQUENCE_GAP")
        target = nodes["target"]
        change = target["data"]["target_qty"] - sum(nodes["opening"]["data"]["positions"].values())
        _require(data["target_id"] == target["record_id"] and _units(data["qty"], 1) == abs(change)
                 and data["side"] == ("BUY" if change > 0 else "SELL"), "ORDER_MISMATCH")
        _require(_time(row["available_at"]) < _time(target["data"]["valid_until"]), "STALE_ORDER")
    elif stage == "execution":
        _check_execution(row, nodes)
    elif stage == "ledger":
        _check_ledger(row, nodes)
    elif stage == "report":
        _fields(data, "ledger_id event_upper_seq nav_cents fees_cents")
        ledger = nodes["ledger"]
        book = ledger["data"]
        _require(data["ledger_id"] == ledger["record_id"]
                 and _units(data["event_upper_seq"]) == book["event_upper_seq"], "REPORT_CUTOFF")
        nav = book["cash_cents"] + sum(book["positions"].values()) * book["mark_price_cents"]
        _require(_units(data["nav_cents"]) == nav and _units(data["fees_cents"]) == book["fees_cents"],
                 "REPORT_AMOUNTS")


def _link(row):
    return dict(record_id=row["record_id"], source_version=row["source_version"], digest=_digest(row))


def _check_node(row, binding, pins, parents, nodes, cutoff):
    _require(row.get("status") not in ("failed", "error", "conflict", "rejected"), "ERROR_EVIDENCE")
    _fields(row, _COMMON)
    _require(all(row[k] == v for k, v in binding.items()), "RUN_OR_VERSION_CONFLICT")
    for key in ("record_id", "source_ref", "source_version"):
        _text(row[key])
    when = _time(row["as_of"])
    _require(when <= _time(row["available_at"]) <= cutoff, "EVIDENCE_TIME")
    _require(row["status"] == "sealed", "UNSEALED_EVIDENCE")
    _require(type(row["data"]) is dict, "INVALID_DATA")
    _require(pins[row["stage"]] == _digest(row), "PIN_MISMATCH")
    _fields(row["parents"], parents)
    for name in parents:
        link = row["parents"][name]
        _fields(link, "record_id source_version digest")
        _require(link["digest"] == pins[name], "PARENT_DIGEST_CONFLICT")
        if name in nodes:
            parent = nodes[name]
            _require(link == _link(parent), "BROKEN_LINK")
            _require(_time(parent["available_at"]) <= when, "PARENT_NOT_AVAILABLE")


def _authorize(auth, trusted, refs, version, cutoff, raw_digest):
    """A separate, host-pinned control.authority projection for this audit only."""
    if auth is None or not trusted.get("authorization"):
        return "AUTHORIZATION_MISSING"
    _fields(auth, "decision_id revision event_id actor source_sha256 subject scope object_id "
                  "object_version disposition issued_at valid_from expires_at")
    _require(_digest(auth) == trusted["authorization"], "AUTHORIZATION_PIN")
    _units(auth["revision"], 1)
    _text(auth["decision_id"])
    _text(auth["actor"])
    _require(_text(auth["event_id"]) not in refs and
             re.fullmatch("[0-9a-f]{64}", _text(auth["source_sha256"]))
             and auth["source_sha256"] != raw_digest
             and auth["source_sha256"] not in trusted["pins"].values()
             and auth["source_sha256"] not in trusted.get("reviews", {}).values(),
             "AUTHORIZATION_NOT_INDEPENDENT")
    binding = trusted["binding"]
    _require(auth["subject"] == binding["account_id"] and auth["scope"] == "D00-12"
             and auth["object_id"] == binding["run_id"] and auth["object_version"] == version,
             "AUTHORIZATION_SCOPE")
    start, end = _time(auth["valid_from"]), _time(auth["expires_at"])
    _require(_time(auth["issued_at"]) <= start < end, "AUTHORIZATION_WINDOW")
    _require(auth["disposition"] in ("grant", "deny", "revoke"), "AUTHORIZATION_INVALID")
    if auth["disposition"] != "grant" or not start <= cutoff < end:
        return "AUTHORIZATION_INACTIVE"
    return None


def _grade(reviews, authorization, trusted, version, cutoff, chain_status, nodes):
    binding = trusted["binding"]
    pins = trusted.get("reviews", {})
    issues = []
    evidence, duplicates = _index(reviews, "level", _LEVELS, issues)
    refs = {r["source_ref"] for r in nodes.values() if type(r.get("source_ref")) is str}
    raw = nodes.get("data", {}).get("data")
    raw_digest = raw.get("records_digest") if type(raw) is dict else None
    grades, prior = {}, None
    for level in _LEVELS:
        row = evidence.get(level)
        state, reason = "unverified", "MISSING_REVIEW"
        try:
            _require(not any(i["stage"] in (level, "level") for i in issues), "REVIEW_CONFLICT")
            if row is not None:
                _require(row.get("status") not in ("failed", "error", "conflict", "rejected"), "FAILED_REVIEW")
                _fields(row, "level run_id scope source_ref source_version verified_at status "
                             "input_digest parent_digest expected actual differences")
                _require(row["run_id"] == binding["run_id"] and row["scope"] == binding["scope"]
                         and row["input_digest"] == version, "REVIEW_SCOPE")
                _require(_text(row["source_ref"]) not in refs, "REVIEW_NOT_INDEPENDENT")
                refs.add(row["source_ref"])
                _text(row["source_version"])
                at = _time(row["verified_at"])
                _require(at <= cutoff, "FUTURE_REVIEW")
                _require(row["status"] in _STATES, "UNKNOWN_REVIEW_STATUS")
                _require(_text(row["expected"]) == _text(row["actual"]) and row["differences"] == [],
                         "REVIEW_DIFFERENCE")
                _require(pins[level] == _digest(row), "REVIEW_PIN")
                if prior is None:
                    _require(row["parent_digest"] is None, "UNEXPECTED_PARENT")
                elif prior in evidence:
                    _require(row["parent_digest"] == _digest(evidence[prior])
                             and _time(evidence[prior]["verified_at"]) <= at, "REVIEW_PARENT")
                state, reason = row["status"], None
                if prior and grades[prior]["status"] != "passed":
                    state, reason = "unverified", "PARENT_NOT_PASSED"
                if level in ("technical", "business"):
                    if chain_status != "passed":
                        state, reason = chain_status, "CHAIN_NOT_PASSED"
                    else:
                        _require(_time(nodes["report"]["available_at"]) <= at, "PREMATURE_REVIEW")
            if level == "business":
                problem = _authorize(authorization, trusted, refs, version, cutoff, raw_digest)
                if state != "failed":
                    if problem:
                        state, reason = "paused", problem
                    elif binding["scope"] != "real" or binding["mode"] != "actual_planning":
                        state, reason = "unverified", "NON_BUSINESS_SCOPE"
                    elif row is not None:
                        _require(_time(authorization["valid_from"]) <= at, "REVIEW_BEFORE_GRANT")
        except KeyError as exc:
            state, reason = "unverified", "MISSING:" + str(exc.args[0])
        except ValueError as exc:
            state, reason = "failed", str(exc)
        grades[level] = dict(status=state, reason=reason)
        if row is not None:
            grades[level]["digest"] = _digest(row)
            for key in ("source_ref", "source_version", "verified_at", "expected", "actual", "differences"):
                if key in row:
                    grades[level][key] = deepcopy(row[key])
        prior = level
    return grades, issues, duplicates


def trace_chain(records, *, trusted, as_of, reviews=(), authorization=None):
    """Inspect normalized rows without mutating them or resolving any reference.

    trusted contains binding (the _BINDING fields) and pins {stage: SHA256}.
    Optional reviews {level: SHA256} and authorization (SHA256) are separate
    trusted pins. Reviews and the D00-12 decision bind the digest of {binding,
    pins}. Missing rows never shrink the denominator. trace follows only
    authenticated links from the report. covered also lists verified islands.
    """
    cutoff = _time(as_of)
    _require(type(trusted) is dict and type(records) in (list, tuple)
             and type(reviews) in (list, tuple), "INVALID_INPUT")
    binding, pins = trusted.get("binding"), trusted.get("pins")
    _require(type(binding) is dict and binding.keys() == set(_BINDING)
             and type(pins) is dict, "TRUSTED_BINDING_REQUIRED")
    for value in binding.values():
        _text(value)
    _require(binding["schema_version"] == "1.0.0" and binding["currency"] == "USD"
             and binding["mode"] in ("trial", "paper_simulation", "actual_planning")
             and binding["scope"] in ("synthetic_only", "isolated", "real")
             and binding["route"] in _SIGNALS, "UNSUPPORTED_BINDING")
    graph = _dependencies(binding["route"])
    _require(pins.keys() <= graph.keys() and type(trusted.get("reviews", {})) is dict
             and trusted.get("reviews", {}).keys() <= set(_LEVELS), "UNEXPECTED_PIN")
    version = _digest(dict(binding=binding, pins=pins))
    issues = []
    nodes, duplicates = _index(records, "stage", graph, issues)
    ids = [node.get("record_id") for node in nodes.values()]
    covered, linked = [], set()
    for stage, parents in graph.items():
        row = nodes.get(stage)
        if row is None:
            if not any(i["stage"] == stage for i in issues):
                issues.append(dict(stage=stage, status="unverified", reason="MISSING_RECORD"))
            continue
        try:
            _check_node(row, binding, pins, parents, nodes, cutoff)
            if stage == "data":
                _require(_time(row["data"]["read_at"]) <= cutoff, "FUTURE_READ")
            _require(ids.count(row["record_id"]) == 1, "DUPLICATE_RECORD_ID")
            linked.add(stage)
            blocked = [k for k in parents if k not in covered]
            if blocked:
                issues.append(dict(stage=stage, status="unverified", reason="BLOCKED_BY", parents=blocked))
                continue
            _check_data(row, nodes)
            covered.append(stage)
        except KeyError as exc:
            issues.append(dict(stage=stage, status="unverified", reason="MISSING:" + str(exc.args[0])))
        except ValueError as exc:
            issues.append(dict(stage=stage, status="failed", reason=str(exc)))

    trace = []
    seen = set()

    def follow(stage):
        if stage in seen or stage not in linked:
            return
        seen.add(stage)
        row = nodes[stage]
        item = dict(_link(row), stage=stage, source_ref=row["source_ref"], parents=deepcopy(row["parents"]),
                    as_of=row["as_of"], available_at=row["available_at"], verified=stage in covered)
        if stage in covered:
            item["data"] = deepcopy(row["data"])
        trace.append(item)
        for parent in graph[stage]:
            follow(parent)

    follow("report")
    for issue in issues:
        source = nodes.get(issue["stage"])
        if source is not None:
            issue.update(source_ref=deepcopy(source.get("source_ref")), digest=_digest(source))
    if any(i["status"] == "failed" for i in issues):
        status = "failed"
    elif len(covered) == len(graph):
        status = "passed"
    else:
        status = "partial" if covered else "unverified"
    grades, conflicts, repeats = _grade(reviews, authorization, trusted, version, cutoff, status, nodes)
    return dict(feature="D00-12", binding=dict(binding), verified_at=as_of, input_digest=version,
                chain_status=status, trace=trace, covered=covered, required=list(graph),
                issues=issues + conflicts, duplicates=duplicates + repeats, grades=grades,
                execution_eligible=False)
