"""Research-only receipts and comparisons of independently supplied observations.

The host owns the connection, transaction, clock and read-only resolvers. A
resolver(kind, ref, *, as_of, read_at) authenticates the source and checks
access at read_at, including on historical reads. None denotes missing evidence.
A card resolver returns the current reviewed judgment envelope at as_of.
Other sources return an immutable record with source_ref and available_at.
No resolver is a command to perform an experiment or create a missing result.
"""
import hashlib
import json
import re
from decimal import Decimal, localcontext

from domains.control.tasks import _stamp
from .judgment import _readable


ARMS = ("research", "quant", "joint")
BASIS = ("decision_at", "end_at", "universe_ref", "cost_ref", "benchmark_ref",
         "rebalance_ref", "currency", "return_unit")


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _text(value):
    return isinstance(value, str) and bool(value.strip()) and value.strip() == value


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _clocks(as_of, read_at):
    historical, actual = _stamp(as_of), _stamp(read_at)
    _check(historical <= actual, "as_of after read_at")
    return historical, actual


def _source(resolve, kind, ref, cutoff, actual):
    if ref is None:
        return None
    _check(_text(ref), "invalid source reference")
    row = resolve(kind, ref, as_of=cutoff, read_at=actual)
    if row is None:
        return None
    _check(row["source_ref"] == ref, "source reference mismatch")
    return row if _readable(row, cutoff) else None


def install(db):
    for table in ("inv_feedback_requests", "inv_feedback_results", "inv_feedback_attempts"):
        db.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            id TEXT PRIMARY KEY NOT NULL, parent TEXT NOT NULL,
            as_of TEXT NOT NULL, read_at TEXT NOT NULL, body TEXT NOT NULL)""")


def _receipt(table, row):
    key, parent, cutoff, actual, raw = row
    body = json.loads(raw)
    _check((body.get("as_of"), body.get("read_at")) == (cutoff, actual) == _clocks(cutoff, actual),
           "receipt clock mismatch")
    if table == "inv_feedback_requests":
        _check(body.get("card_id") == parent and body.get("request_id") == key
               and _digest(body.get("plan")) == body.get("plan_sha256"), "request binding mismatch")
    elif table == "inv_feedback_results":
        _check(body.get("request_id") == parent and key == _digest([parent, body.get("result_ref")]),
               "result binding mismatch")
    else:
        _check(key == _digest([parent, body.get("run_id")]), "attempt binding mismatch")
    return body


def _stored(db, table, key):
    row = db.execute(f"SELECT id,parent,as_of,read_at,body FROM {table} WHERE id=?", (key,)).fetchone()
    return _receipt(table, row) if row else None


def _save(db, table, key, parent, body, cutoff, actual):
    _check(db.in_transaction, "caller transaction required")
    item = dict(body, as_of=cutoff, read_at=actual)
    db.execute(f"""INSERT INTO {table} (id,parent,as_of,read_at,body) VALUES (?,?,?,?,?)
                   ON CONFLICT(id) DO NOTHING""", (key, parent, cutoff, actual, _json(item)))
    found = _stored(db, table, key)
    _check(all(found[k] == v for k, v in body.items()), "immutable receipt conflict")
    _check(found["as_of"] <= cutoff and found["read_at"] <= actual, "receipt clock regression")
    return found


def submit(db, *, run_id, card_id, version, experiment_version, as_of, read_at, resolve):
    """Register a validation request. No score is required for a research handoff."""
    cutoff, actual = _clocks(as_of, read_at)
    _check(all(map(_text, (run_id, card_id, experiment_version))) and
           type(version) is int and version > 0, "invalid request identity")
    card_row = resolve("reviewed_card", card_id, as_of=cutoff, read_at=actual)
    def reject(reason):
        key = _digest(["research-validation/1", run_id, card_id, version, experiment_version])
        return {"request_id": key, "status": "rejected", "reason": reason}

    if (not card_row or card_row.get("judgment_id") != card_id
            or type(card_row.get("version")) is not int or card_row["version"] != version):
        return reject("reviewed_card_version_unavailable")
    card = card_row.get("card")
    clocks = ("published_at", "received_at", "effective_at", "visible_at")
    if (not card or card.get("judgment_id") != card_id or card.get("withdrawn")
            or card_row.get("state") in ("withdrawn", "expired")
            or not all(card_row.get(k) for k in clocks) or not _readable(card_row, cutoff, "visible_at")
            or not card.get("decision_at") or not card.get("valid_until")):
        return reject("card_inactive")
    published, received, effective, visible = (_stamp(card_row[k]) for k in clocks)
    if (not _stamp(card["decision_at"]) <= min(published, effective) or published > received
            or not max(received, effective) <= visible <= cutoff < _stamp(card["valid_until"])):
        return reject("card_inactive")
    study = card.get("hypothesis")
    plan = study.get("plan") if isinstance(study, dict) else None
    required = ("id", "version", "statement", "measure", "target", "falsifier",
                "reviewer", "data_ref", "start", "end", "review_at")
    if (not isinstance(plan, dict) or not all(_text(plan.get(k)) for k in required)
            or study.get("plan_sha256") != _digest(plan)
            or not _stamp(plan["start"]) < _stamp(plan["end"]) <= _stamp(plan["review_at"])):
        return reject("incomplete_or_unbound_test_plan")
    if not _text(card.get("instrument_id")) or card.get("path") not in ("value", "short_term"):
        return reject("missing_research_scope")
    plan_hash = study["plan_sha256"]
    key = _digest(["research-validation/2", card_id, version, plan_hash, experiment_version])
    prior = _stored(db, "inv_feedback_requests", key)
    if prior is None:
        # Preserve references to receipts issued before run and request IDs were separated.
        legacy = db.execute("""SELECT id,parent,as_of,read_at,body FROM inv_feedback_requests WHERE parent=?
            AND json_extract(body,'$.schema_version')='1' AND json_extract(body,'$.card_version')=?
            AND json_extract(body,'$.plan_sha256')=? AND json_extract(body,'$.experiment_version')=?
            ORDER BY as_of,read_at,id LIMIT 1""", (card_id, version, plan_hash, experiment_version)).fetchone()
        if legacy:
            prior = _receipt("inv_feedback_requests", legacy)
            key = prior["request_id"]
    body = dict(schema_version=prior["schema_version"] if prior else "2", request_id=key,
                run_id=prior["run_id"] if prior else run_id, card_id=card_id,
                card_version=version, card_digest=_digest(card_row["card"]), source_ref=card_id,
                instrument_id=card["instrument_id"], path=card["path"], plan=plan,
                plan_sha256=plan_hash, experiment_version=experiment_version,
                status="accepted", reason="validation_request_registered")
    request = _save(db, "inv_feedback_requests", key, card_id, body, cutoff, actual)
    if run_id == request["run_id"]:
        cutoff, actual = request["as_of"], request["read_at"]
    attempt = _save(db, "inv_feedback_attempts", _digest([key, run_id]), key,
                    {"run_id": run_id}, cutoff, actual)
    return request | attempt


def attach(db, request_id, result_ref, *, as_of, read_at, resolve, review_gaps=()):
    """Preserve each result, including mismatches and negative findings."""
    cutoff, actual = _clocks(as_of, read_at)
    req = _stored(db, "inv_feedback_requests", request_id)
    _check(req and req["as_of"] <= cutoff and req["read_at"] <= actual, "unknown request at cutoff")
    row = _source(resolve, "experiment_result", result_ref, cutoff, actual)
    _check(row is not None, "result unavailable")
    plan = req["plan"]
    expected = dict(request_id=request_id, experiment_version=req["experiment_version"],
                    hypothesis_id=plan["id"], hypothesis_version=plan["version"],
                    plan_sha256=req["plan_sha256"], instrument_id=req["instrument_id"])
    # Older results identify the card through request_id alone.
    expected.update({k: req[k] for k in ("card_id", "card_version", "card_digest") if k in row})
    differences = [k for k, v in expected.items() if type(row.get(k)) is not type(v) or row[k] != v]
    # A host replay may supply additional mismatches, never remove the checks above.
    differences.extend(review_gaps)
    tested = row.get("tested_plan")
    if not isinstance(tested, dict) or _digest(tested) != req["plan_sha256"]:
        differences.append("tested_plan")
    observed = row.get("outcome")
    _check(observed in ("supported", "not_supported", "indeterminate", "failed")
           and all(_text(row.get(k)) for k in ("next_step", "finding", "experiment_id"))
           and isinstance(row.get("limitations"), list) and all(map(_text, row["limitations"])),
           "incomplete experimental result")
    if _stamp(row["available_at"]) < _stamp(plan["end"]):
        differences.append("observation_window_incomplete")
    if _stamp(row["available_at"]) < req["as_of"]:
        differences.append("result_predates_request")
    assessment = "indeterminate" if differences or observed == "failed" else observed
    body = dict(result_ref=result_ref, request_id=request_id, source_digest=_digest(row),
                source_binding={k: row.get(k) for k in expected}, experiment_id=row["experiment_id"],
                finding=row["finding"], tested_plan=tested, available_at=row["available_at"], outcome=observed,
                limitations=row["limitations"], mismatches=differences,
                assessment=assessment, next_step=row["next_step"])
    return _save(db, "inv_feedback_results", _digest([request_id, result_ref]),
                 request_id, body, cutoff, actual)


def history(db, card_id, *, as_of, read_at, authorize_read):
    """Return the card's validation receipts under both historical and actual clocks."""
    cutoff, actual = _clocks(as_of, read_at)
    def require_access(kind, ref):
        if authorize_read(kind, ref, read_at=actual) is not True:
            raise PermissionError("research history read denied")

    require_access("reviewed_card", card_id)

    def children(table, parent):
        return [_receipt(table, row) for row in db.execute(
            f"""SELECT id,parent,as_of,read_at,body FROM {table}
                WHERE parent=? AND as_of<=? AND read_at<=? ORDER BY as_of,read_at,id""",
            (parent, cutoff, actual))]
    records = children("inv_feedback_requests", card_id)
    for req in records:
        attempts = children("inv_feedback_attempts", req["request_id"])
        if req["schema_version"] == "1" and not any(a["run_id"] == req["run_id"] for a in attempts):
            attempts.insert(0, {k: req[k] for k in ("run_id", "as_of", "read_at")})
        req["attempts"] = attempts
        results = children("inv_feedback_results", req["request_id"])
        for result in results:
            require_access("experiment_result", result["result_ref"])
        req["feedback"] = results
    return records


def _members(values):
    _check(isinstance(values, (tuple, list)) and all(map(_text, values)), "invalid security IDs")
    result = set(values)
    _check(len(result) == len(values), "duplicate security ID")
    return result


def _fixed(value):
    _check(isinstance(value, str) and re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", value),
           "expected fixed-point decimal string")
    return Decimal(value)


def _difference(left, right):
    with localcontext() as ctx:
        ctx.prec = max(left.adjusted(), right.adjusted()) - min(
            left.as_tuple().exponent, right.as_tuple().exponent) + 3
        return format(left - right, "f")


def _basis(row):
    return tuple(_stamp(row[k]) if k in ("decision_at", "end_at") else row[k] for k in BASIS)


def _coverage(resolve, kind, ref, period, cutoff, actual):
    row = _source(resolve, kind, ref, cutoff, actual)
    if row is None:
        return None
    _check(row["period_id"] == period["period_id"] and row["universe_ref"] == period["universe_ref"]
           and _stamp(row["decision_at"]) == cutoff, "coverage period or universe mismatch")
    return _members(row["members"])


def compare_period(period, *, as_of, read_at, resolve, score_limits=()):
    """Compare supplied net returns for exactly the common sample of one frozen period.

    period is the caller's independent frozen specification, including result_refs
    and arm_versions by arm. Source member lists are permanent security IDs.
    Coverage is resolved at decision time. Outcomes use the later review cutoff.
    """
    cutoff, actual = _clocks(as_of, read_at)
    basis = _basis(period)
    decision, end = basis[:2]
    _check(all(_text(period[k]) for k in (*BASIS, "period_id")) and decision < end
           and decision <= cutoff and period["return_unit"] in ("fraction", "percent"),
           "invalid period basis")
    _check(set(period["arm_versions"]) == set(ARMS) and all(map(_text, period["arm_versions"].values()))
           and not set(period["result_refs"]).difference(ARMS), "invalid arm bindings")
    pool = _source(resolve, "universe", period["universe_ref"], decision, actual)
    result = dict(period_id=period["period_id"], basis={k: period[k] for k in BASIS},
                  as_of=cutoff, read_at=actual, arms={}, differences={}, limitations=[])
    if pool is None:
        return dict(result, status="missing_universe", coverage=None)
    _check(pool["period_id"] == period["period_id"] and _stamp(pool["decision_at"]) == decision,
           "universe period mismatch")
    eligible, excluded = _members(pool["eligible"]), _members(pool["ineligible"])
    unknown = _members(pool["unknown"])
    roster = _members(pool["candidate_ids"])
    _check(not (eligible & excluded or eligible & unknown or excluded & unknown)
           and roster == eligible | excluded | unknown, "inconsistent eligibility roster")
    _check(type(pool["candidate_set_complete"]) is bool, "unknown roster completeness")
    complete = pool["candidate_set_complete"] and not unknown
    if not complete:
        result["limitations"].append("full_eligibility_denominator_unknown")
    research = _coverage(resolve, "research_coverage", period["research_ref"], period, decision, actual)
    scores = _coverage(resolve, "score_batch", period["score_ref"], period, decision, actual)
    seen = (research or set()) | (scores or set())
    research_set, scored = eligible & (research or set()), eligible & (scores or set())
    common = research_set & scored
    coverage = dict(eligible=sorted(eligible), denominator=len(eligible) if complete else None,
                    known_eligible=len(eligible), ineligible=sorted(excluded), unknown_eligibility=sorted(unknown),
                    outside_universe=sorted(seen - roster), missing_batch=scores is None,
                    missing_research_batch=research is None, scored=len(scored) if scores is not None else None,
                    missing_scores=sorted(eligible - scored) if scores is not None else None,
                    missing_research=sorted(eligible - research_set) if research is not None else None,
                    common_sample=sorted(common), research_only=sorted(research_set - scored) if scores is not None and research is not None else None,
                    score_only=sorted(scored - research_set) if scores is not None and research is not None else None)
    result["coverage"] = coverage
    if research is not None and scores is not None and research_set != scored:
        result["limitations"].append("coverage_differs")
    if seen - eligible:
        result["limitations"].append("input_contains_nonmembers")
    # Keep each arm's failures and observed amounts even when comparison is impossible.
    selections = {}
    for arm in ARMS:
        ref = period["result_refs"].get(arm)
        report = _source(resolve, "period_result", ref, cutoff, actual)
        reasons = []
        entry = result["arms"][arm] = dict(source_ref=ref, gaps=reasons)
        if arm != "research" and scores is None:
            reasons.append("missing_score_batch")
        if arm != "quant" and research is None:
            reasons.append("missing_research_batch")
        if report is None:
            reasons.append("missing_result")
            continue
        dependencies = {"research": ("research_ref",), "quant": ("score_ref",),
                        "joint": ("research_ref", "score_ref")}[arm]
        if (any(report.get(k) != period[k] for k in dependencies) or report["arm"] != arm or report["period_id"] != period["period_id"]
                or report["arm_version"] != period["arm_versions"][arm] or _basis(report) != basis
                or _stamp(report["available_at"]) < end):
            reasons.append("result_basis_mismatch")
            continue
        _check(isinstance(report["limitations"], list) and all(map(_text, report["limitations"])),
               "invalid report limitations")
        entry["limitations"] = report["limitations"]
        if report.get("failure") is not None:
            _check(_text(report["failure"]), "missing failure reason")
            reasons.append(report["failure"])
        if report.get("sample") is None or report.get("selected") is None:
            reasons.append("missing_selection_data")
            continue
        sample, selected = _members(report["sample"]), _members(report["selected"])
        allowed = {"research": research_set, "quant": scored, "joint": common}[arm]
        if not selected <= sample <= allowed:
            reasons.append("result_outside_coverage")
        if sample != common:
            reasons.append("not_common_sample")
        if not reasons:
            selections[arm] = selected
        entry.update(sample=sorted(sample), selected=list(report["selected"]) if reasons else sorted(selected))
        if report.get("failure") is not None:
            continue
        if report.get("net_return") is None or report.get("benchmark_return") is None:
            reasons.append("missing_return")
        else:
            net, benchmark = map(_fixed, (report["net_return"], report["benchmark_return"]))
            entry.update(net_return=format(net, "f"), benchmark_return=format(benchmark, "f"))
    if not common:
        result["limitations"].append("empty_common_sample")
    if cutoff < end:
        result["limitations"].append("observation_window_incomplete")
    result["limitations"].extend(score_limits)
    comparable = (complete and bool(common) and not score_limits and cutoff >= end
                  and all(not a["gaps"] for a in result["arms"].values()))
    if comparable and len({_fixed(a["benchmark_return"]) for a in result["arms"].values()}) != 1:
        result["limitations"].append("benchmark_result_mismatch")
        comparable = False
    for baseline in ("research", "quant"):
        if baseline not in selections or "joint" not in selections:
            result["differences"][baseline] = {"status": "not_computable"}
            continue
        base, joint = selections[baseline], selections["joint"]
        difference = dict(added=sorted(joint - base), lost=sorted(base - joint), net_count=len(joint)-len(base))
        result["differences"][baseline] = difference
        if comparable:
            difference["net_return_delta"] = _difference(
                _fixed(result["arms"]["joint"]["net_return"]), _fixed(result["arms"][baseline]["net_return"]))
    return dict(result, status="comparable_common_sample" if comparable else "not_comparable")


def compare_periods(periods, *, as_of, read_at, resolve):
    """Use the caller's period roster, preserving missing batches and empty periods."""
    _clocks(as_of, read_at)
    results = {}
    for period in periods:
        key = period["period_id"]
        _check(key not in results, "duplicate period")
        results[key] = compare_period(period, as_of=as_of, read_at=read_at, resolve=resolve)
    return results
