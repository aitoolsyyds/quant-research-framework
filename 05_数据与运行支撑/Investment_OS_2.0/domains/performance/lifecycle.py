"""S08-06..11. Pure, read-only review of host-authenticated JSON snapshots.

No state changes or decisions are issued. The host pins complete D00 histories
through the relevant instant and current evidence independently of requests,
including real/fixture classification, native human identity and review lineage.
trusted[role] is digest(record), not the report's internal sha256. A digest
checks binding, never authenticity. Retain superseded versions at the host.
Windows are half-open, times retain their supplied offsets, money is USD cents.
"""
from fractions import Fraction

from domains.control.authority import ISSUE_FIELDS, _decision_status
from domains.control.contracts import _hash, _require, _text, digest
from domains.data_support.point_in_time import _number, _time
from domains.execution.admission import _fields, _pin, _units
from .experiments import (_CLOCK, _SCOPE, _clock, _context, _read, _report, _texts, _unique)


def _scope_of(ctx):
    return {key: ctx[key] for key in _SCOPE.split()}


def _decision(ctx, terms, version, history, trusted, scope, earliest, at, amount):
    """Use D00 decision.history, including revocations. Match the latest revision."""
    _pin(trusted, "decisions", history)
    _require(type(history) is list and history, "DECISION_HISTORY_REQUIRED")
    seen, last = set(), None
    for revision, row in enumerate(history, 1):
        _fields(row, "decision_id event_id revision subject scope object_id object_version currency "
                "max_minor actor source_sha256 issued_at valid_from expires_at disposition recorded_at",
                exact=True)
        _texts(row, "decision_id event_id actor subject object_id scope object_version")
        _hash(row["source_sha256"])
        _units(row["max_minor"])
        _require(_units(row["revision"], 1) == revision and row["event_id"] not in seen
                 and row["decision_id"] == history[0]["decision_id"], "DECISION_REVISION")
        seen.add(row["event_id"])
        issued, recorded = _time(row["issued_at"]), _time(row["recorded_at"])
        _require((last is None or last <= recorded) and issued <= recorded <= at
                 and issued <= _time(row["valid_from"]) < _time(row["expires_at"])
                 and row["disposition"] in ("grant", "deny", "revoke"), "DECISION_TIME")
        if last is not None:
            _require(_time(history[revision - 2]["issued_at"]) <= issued, "STALE_DECISION")
        last = recorded
    current = history[-1]
    expected = dict(subject=ctx["account_id"], object_id=terms["proposal_id"], object_version=version,
                    scope="strategy." + scope, currency="USD")
    _require(all(current[k] == v for k, v in expected.items())
             and _time(current["issued_at"]) >= earliest, "DECISION_BINDING")
    status = _decision_status(dict(current, valid_from=_time(current["valid_from"]),
                                   expires_at=_time(current["expires_at"])),
                              dict(expected, amount_minor=amount, revision=current["revision"]), at)
    return dict(status, decision_id=current["decision_id"], actor=current["actor"],
                expires_at=current["expires_at"], history_digest=digest(history))


def review_proposal(ctx, impact, challenge, terms, *, trusted, decisions=None, previous=None):
    """S08-06. Only review a shadow proposal, never approve a strategy.

    D00 scope strategy.shadow binds proposal_digest, including exact versions,
    change, evidence, risk, budget, data scope and fallback. A new revision
    must link its predecessor. Without a decision return a reviewable draft.
    """
    now = _context(ctx)
    for name, record in (("impact", impact), ("challenge", challenge)):
        _read(ctx, record, name)
        _pin(trusted, name, record)
    result = challenge["result"]
    plan = result["plan"]
    _require(result["candidate"] == impact["candidate"]
             and plan["baseline"]["version"] == impact["change"]["current_version"],
             "CHANGE_MISMATCH")
    _fields(terms, "proposal_id revision supersedes reason created_at risks rollback_plan disable_plan "
            "task_id data_refs fee_limit_cents window_start window_end", exact=True)
    _texts(terms, "proposal_id reason rollback_plan disable_plan task_id")
    _unique(terms["risks"])
    _unique(terms["data_refs"])
    amount = _units(terms["fee_limit_cents"])
    revision = _units(terms["revision"], 1)
    created = _time(terms["created_at"])
    _require(max(_time(impact["as_of"]), _time(challenge["as_of"])) <= created <= now
             and created < _time(terms["window_start"]) < _time(terms["window_end"]), "PROPOSAL_TIME")
    if previous is None:
        _require(revision == 1 and terms["supersedes"] is None, "PREVIOUS_PROPOSAL_REQUIRED")
    else:
        _read(ctx, previous, "proposal")
        _pin(trusted, "previous", previous)
        _require(terms["proposal_id"] == previous["terms"]["proposal_id"]
                 and revision == previous["terms"]["revision"] + 1
                 and terms["supersedes"] == previous["proposal_digest"]
                 and created >= _time(previous["as_of"]), "PROPOSAL_REVISION")
    subject = dict(scope=_scope_of(ctx), terms=terms, change=impact["change"],
                   candidate=result["candidate"], impact_digest=impact["sha256"],
                   challenge_digest=challenge["sha256"])
    version = digest(subject)
    gaps = []
    if impact["status"] != "mapped":
        gaps.append("unresolved_impact")
    if challenge["status"] != "retain_for_review":
        gaps.append("unsupported_challenge")
    decision = None
    status = "pending"
    if decisions is not None:
        decision = _decision(ctx, terms, version, decisions, trusted, "shadow", created, now, amount)
        status = {"applicable": "approved", "denied": "rejected", "revoked": "revoked"}.get(
            decision["status"], "not_applicable")
    validation = result["validation"]
    return _report(ctx, "proposal", "blocked" if gaps else status, **subject,
                   proposal_digest=version, decision=decision, gaps=gaps,
                   producers=[plan[k]["producer"] for k in ("baseline", "candidate")],
                   validation_ref=validation["source_ref"], validation_run=validation["run_id"],
                   evidence_type=validation["evidence_type"], effect="none")


def review_shadow(ctx, proposal, receipt, *, trusted):
    """S08-07. Compare a single paired, read-only task on one position snapshot.

    fee_cents on the receipt is total evaluation spend. Arm fee_cents are
    quoted costs, never debits. trusted['decisions'] must be a fresh pin of
    the D00 decision history through the task, including any revocation.
    """
    _read(ctx, proposal, "proposal")
    _pin(trusted, "proposal", proposal)
    _pin(trusted, "receipt", receipt)
    _fields(receipt, "proposal_digest decision_ref task_id position_id instrument_id source_ref "
            "evidence_type started_at read_only fee_cents data_refs current candidate anomalies "
            "applicable target_before target_after ledger_before ledger_after " + _CLOCK, exact=True)
    _texts(receipt, "task_id position_id instrument_id source_ref")
    _clock(receipt, _time(ctx["as_of"]))
    terms, decision = proposal["terms"], proposal["decision"]
    _require(proposal["status"] == "approved" and receipt["proposal_digest"] == proposal["proposal_digest"]
             and receipt["decision_ref"] == decision["source_ref"], "SHADOW_NOT_APPROVED")
    _require(trusted.get("decisions") == decision["history_digest"], "SHADOW_AUTHORITY_CHANGED")
    _require(receipt["evidence_type"] in ("fixture", "real") and type(receipt["applicable"]) is bool,
             "SHADOW_EVIDENCE")
    start = _time(receipt["started_at"])
    _require(_time(proposal["as_of"]) <= start <= _time(receipt["published_at"])
             < _time(decision["expires_at"]), "SHADOW_WINDOW")
    issues = []
    if receipt["task_id"] != terms["task_id"] or receipt["read_only"] is not True:
        issues.append("task_scope")
    if _units(receipt["fee_cents"]) > terms["fee_limit_cents"]:
        issues.append("budget_exceeded")
    if not _unique(receipt["data_refs"]) <= set(terms["data_refs"]):
        issues.append("data_scope")
    for key in ("target", "ledger"):
        before, after = receipt[key + "_before"], receipt[key + "_after"]
        _hash(before)
        _hash(after)
        if before != after:
            issues.append(key + "_changed")
    _unique(receipt["anomalies"], empty=True)
    delta, run_ids = None, []
    if issues:
        status = "stopped"
    else:
        for arm, version in (("current", proposal["change"]["current_version"]),
                             ("candidate", proposal["candidate"]["version"])):
            row = receipt[arm]
            _fields(row, "version run_id source_ref qty price_cents fee_cents", exact=True)
            _texts(row, "run_id source_ref")
            _require(row["version"] == version, "METHOD_VERSION")
            _units(row["qty"])
            _units(row["price_cents"], 1)
            _units(row["fee_cents"])
        left, right = receipt["current"], receipt["candidate"]
        run_ids = [left["run_id"], right["run_id"]]
        _unique([*run_ids, proposal["validation_run"]])
        _unique([left["source_ref"], right["source_ref"], proposal["validation_ref"]])
        delta = {k: right[k] - left[k] for k in ("qty", "price_cents", "fee_cents")}
        status = "evaluated" if receipt["applicable"] and not receipt["anomalies"] else "review"
    return _report(ctx, "shadow", status, proposal_digest=proposal["proposal_digest"],
                   receipt_digest=digest(receipt), evidence_type=receipt["evidence_type"],
                   position_id=receipt["position_id"], instrument_id=receipt["instrument_id"],
                   task_id=receipt["task_id"], evidence_ref=receipt["source_ref"],
                   run_ids=run_ids,
                   delta=delta, issues=issues, anomalies=receipt["anomalies"],
                   applicable=status == "evaluated", effect="none")


def review_recovery(ctx, drill, *, trusted):
    """S08-08. Verify supplied isolated restoration manifests, never migrate.

    Each manifest maps file and dependency names to SHA-256 pins. Only a
    verified, reversible drill supports rollback. A partial restore fails.
    """
    now = _context(ctx)
    _pin(trusted, "drill", drill)
    _fields(drill, "scope source_ref old_version new_version old_format new_format backup_id copy_id "
            "active_id active_before active_after steps migration_passed irreversible "
            "rollback_plan disable_plan disable_verified rollback_condition backup restored started_at "
            + _CLOCK, exact=True)
    _texts(drill, "source_ref old_version new_version old_format new_format rollback_condition "
           "rollback_plan disable_plan")
    _clock(drill, now)
    _require(drill["scope"] == _scope_of(ctx) and _time(drill["started_at"]) <= _time(drill["published_at"])
             and drill["old_version"] != drill["new_version"], "DRILL_BINDING")
    _unique([drill[k] for k in ("backup_id", "copy_id", "active_id")])
    _unique(drill["steps"])
    _unique(drill["irreversible"], empty=True)
    _hash(drill["active_before"])
    _hash(drill["active_after"])
    _require(drill["active_before"] == drill["active_after"], "ACTIVE_STATE_CHANGED")
    _require(type(drill["migration_passed"]) is bool and type(drill["disable_verified"]) is bool,
             "MISSING_MIGRATION_RESULT")
    mismatches = {}
    for key in ("backup", "restored"):
        _fields(drill[key], "files dependencies", exact=True)
    for part in ("files", "dependencies"):
        expected, observed = drill["backup"][part], drill["restored"][part]
        _require(type(expected) is dict and expected and type(observed) is dict, "EMPTY_MANIFEST")
        for table in (expected, observed):
            for name, checksum in table.items():
                _text(name)
                _hash(checksum)
        diff = sorted(k for k in expected.keys() | observed.keys() if expected.get(k) != observed.get(k))
        if diff:
            mismatches[part] = diff
    status = "verified"
    if mismatches or not drill["migration_passed"] or not drill["disable_verified"]:
        status = "failed"
    elif drill["irreversible"]:
        status = "disable_only"
    return _report(ctx, "recovery", status, drill=drill, mismatches=mismatches,
                   rollback_verified=status == "verified", effect="none")


def _score_number(value):
    _require(type(value) in (str, int), "EXPECTED_EXACT_SCORE")
    return Fraction(_number(value))


def _window(window, scope, fields, now, ids, keys):
    _fields(window, "scope source_ref start end observations", exact=True)
    _require(window["scope"] == scope, "WINDOW_SCOPE")
    _text(window["source_ref"])
    start, end = _time(window["start"]), _time(window["end"])
    rows = window["observations"]
    _require(start < end <= now and type(rows) is list, "DRIFT_WINDOW")
    samples = {k: [] for k in ("score", "net_bps")}
    missing = {k: 0 for k in fields}
    for row in rows:
        _fields(row, "observation_id instrument_id at available_at missing score net_bps", exact=True)
        obs = _text(row["observation_id"])
        key = (_text(row["instrument_id"]), _time(row["at"]))
        _require(obs not in ids and key not in keys, "DUPLICATE_OBSERVATION")
        ids.add(obs)
        keys.add(key)
        _require(start <= key[1] < end and key[1] <= _time(row["available_at"]) <= now,
                 "OBSERVATION_TIME")
        gaps = _unique(row["missing"], empty=True)
        _require(gaps <= fields, "UNKNOWN_MISSING_FIELD")
        for field in gaps:
            missing[field] += 1
        if row["score"] is not None:
            samples["score"].append(_score_number(row["score"]))
        if row["net_bps"] is not None:
            _require(type(row["net_bps"]) is int, "EXPECTED_INTEGER_BPS")
            samples["net_bps"].append(row["net_bps"])
    return {**{"missing." + k: (10000 * n, len(rows)) for k, n in missing.items()},
            **{k: (sum(v), len(v)) for k, v in samples.items()}}


def assess_drift(ctx, policy, history, current):
    """S08-09. Compare missing-rate increases (bps), absolute mean shifts in
    scores (integers or decimal strings) and net bps. None is absent. Return exact
    delta fractions and sample counts, never a verdict on a factor.
    """
    return _assess_drift(ctx, policy, history, current, None)


def _assess_drift(ctx, policy, history, current, returns):
    now = _context(ctx)
    _fields(policy, "rule_version frozen_at fields min_samples missing_bps score_delta net_delta_bps",
            exact=True)
    _text(policy["rule_version"])
    fields = _unique(policy["fields"])
    minimum = _units(policy["min_samples"], 1)
    thresholds = {k: _units(policy[k], 1) for k in ("missing_bps", "net_delta_bps")}
    thresholds["score_delta"] = _score_number(policy["score_delta"])
    _require(thresholds["score_delta"] > 0, "INVALID_SCORE_THRESHOLD")
    _require(thresholds["missing_bps"] <= 10000, "INVALID_MISSING_THRESHOLD")
    ids, keys = set(), set()
    a, b = (_window(w, _scope_of(ctx), fields, now, ids, keys) for w in (history, current))
    _require(_time(history["end"]) <= _time(current["start"])
             and _time(policy["frozen_at"]) <= _time(current["start"])
             and history["source_ref"] != current["source_ref"], "DRIFT_BASIS")
    if returns is not None:
        _require(a["net_bps"][1] == b["net_bps"][1] == 0, "DRIFT_RETURN_CONFLICT")
        split = _time(current["start"])
        for period in returns["periods"]:
            metrics = a if _time(period["start_at"]) < split else b
            total, count = metrics["net_bps"]
            metrics["net_bps"] = total + Fraction(period["net_return"]) * 10000, count + 1
    results, alerts, insufficient = {}, [], []
    for metric in sorted(a):
        (x, n), (y, m) = a[metric], b[metric]
        result = results[metric] = dict(history_count=n, current_count=m, delta=None)
        if min(n, m) < minimum:
            insufficient.append(metric)
            continue
        delta = Fraction(y, m) - Fraction(x, n)
        result["delta"] = dict(numerator=delta.numerator, denominator=delta.denominator)
        limit = {"score": "score_delta", "net_bps": "net_delta_bps"}.get(metric, "missing_bps")
        if (delta if metric.startswith("missing.") else abs(delta)) >= thresholds[limit]:
            alerts.append(metric)
    status = "investigate" if alerts else "insufficient" if insufficient else "no_alert"
    return _report(ctx, "drift", status, metrics=results, alerts=alerts, insufficient=insufficient,
                   policy=policy, sources=[history["source_ref"], current["source_ref"]],
                   windows_digest=digest([history, current]), factor_invalidated=False,
                   **({"returns_digest": returns["digest"]} if returns is not None else {}))


def review_issue(ctx, issue, attempts, *, trusted):
    """S08-10. Original D00 issue plus ordered repair and independent retest evidence.

    A recorded file edit or self-review remains open. Preserve every attempt,
    including a failed retest of a previously fixed issue.
    """
    now = _context(ctx)
    _pin(trusted, "issue", issue)
    _pin(trusted, "attempts", attempts)
    _fields(issue, " ".join(ISSUE_FIELDS) + " case_id opened_at", exact=True)
    for value in issue.values():
        _text(value)
    previous = _time(issue["opened_at"])
    _require(previous <= now and issue["priority"] in ("low", "medium", "high", "critical")
             and type(attempts) is list, "INVALID_ISSUE")
    seen = {issue["event_id"], issue["evidence"]}
    closure, reasons = None, ["no_retest"]
    for row in attempts:
        _fields(row, "event_id issue_digest case_id fix_ref fix_by fixed_at retest_result "
                "retest_evidence tester tested_at " + _CLOCK, exact=True)
        _texts(row, "fix_ref fix_by event_id case_id")
        fixed = _time(row["fixed_at"])
        _require(row["event_id"] not in seen and row["issue_digest"] == digest(issue)
                 and previous <= fixed <= _time(row["published_at"]), "ISSUE_HISTORY")
        seen.add(row["event_id"])
        previous = _clock(row, now)
        outcome = row["retest_result"]
        reasons, closure = [], None
        if outcome == "not_run":
            _require(all(row[k] is None for k in ("tester", "tested_at", "retest_evidence")),
                     "CONFLICTING_RETEST")
            reasons.append("no_retest")
            continue
        _texts(row, "tester retest_evidence")
        _require(outcome in ("passed", "failed") and fixed < _time(row["tested_at"])
                 <= _time(row["published_at"]), "INVALID_RETEST")
        ref = row["retest_evidence"]
        _require(ref not in seen and ref != row["fix_ref"], "REUSED_EVIDENCE")
        seen.add(ref)
        if row["case_id"] != issue["case_id"]:
            reasons.append("different_case")
        if row["tester"] in (issue["owner"], row["fix_by"]):
            reasons.append("self_review")
        if outcome != "passed":
            reasons.append("retest_failed")
        if not reasons:
            closure = ref
    return _report(ctx, "issue", "closed" if closure else "open", issue=issue,
                   attempts=attempts, closure_ref=closure, reasons=reasons, effect="none")


def _verify_transition(ctx, proposal, verification, shadow, recovery, trusted, action):
    _pin(trusted, "verification", verification)
    _fields(verification, "proposal_digest shadow_digest recovery_digest reviewer run_id source_ref "
            "evidence_type result " + _CLOCK, exact=True)
    _texts(verification, "reviewer run_id source_ref")
    ready = _clock(verification, _time(ctx["as_of"]))
    _require(verification["proposal_digest"] == proposal["proposal_digest"]
             and verification["result"] == "passed" and verification["evidence_type"] in ("fixture", "real")
             and _time(verification["published_at"]) >= _time(proposal["as_of"]),
             "TRANSITION_VERIFICATION")
    _require(verification["reviewer"] not in proposal["producers"]
             and verification["source_ref"] != proposal["validation_ref"]
             and verification["run_id"] != proposal["validation_run"], "INDEPENDENT_VERIFICATION")
    if action == "adopt":
        _require(proposal["status"] == "approved" and shadow is not None and recovery is not None,
                 "ADOPTION_PREREQUISITES")
        _require(verification["evidence_type"] == proposal["evidence_type"], "CHALLENGE_EVIDENCE_TYPE")
    for kind, report in (("shadow", shadow), ("recovery", recovery)):
        expected = verification[kind + "_digest"]
        if report is None:
            _require(expected is None, "UNRESOLVED_VERIFICATION")
            continue
        _read(ctx, report, kind)
        _pin(trusted, kind, report)
        _require(expected == report["sha256"]
                 and _time(report["as_of"]) <= _time(verification["published_at"]),
                 "VERIFICATION_BINDING")
    if shadow is not None:
        _require(shadow["proposal_digest"] == proposal["proposal_digest"]
                 and shadow["evidence_type"] == verification["evidence_type"]
                 and verification["source_ref"] != shadow["evidence_ref"]
                 and verification["run_id"] not in shadow["run_ids"], "SHADOW_BINDING")
    if recovery is not None:
        drill = recovery["drill"]
        _require(drill["old_version"] == proposal["change"]["current_version"]
                 and drill["new_version"] == proposal["candidate"]["version"]
                 and all(drill[k] == proposal["terms"][k] for k in ("rollback_plan", "disable_plan"))
                 and verification["source_ref"] != drill["source_ref"], "RECOVERY_BINDING")
    if action == "adopt":
        _require(shadow["status"] == "evaluated" and recovery["status"] in ("verified", "disable_only"),
                 "FAILED_PREREQUISITE")
    return ready


def audit_transition(ctx, proposal, event, *, decisions, verification, trusted,
                     shadow=None, recovery=None):
    """S08-11. Audit a past cutover, disablement or retirement. No switching.

    D00 strategy.{adopt,disable,retire} object_version must be
    digest([proposal_digest, digest(verification)]). The independent receipt
    binds exactly the reviewed shadow and recovery. For disable/retire those
    reports may be absent. trusted['usage'] independently pins a consumer
    task receipt for adoption. Fixture evidence can only attest a rehearsal.
    A failed cutover without a proven safe state yields stop_required.
    """
    _read(ctx, proposal, "proposal")
    _pin(trusted, "proposal", proposal)
    _pin(trusted, "event", event)
    _fields(event, "action proposal_digest verification_digest decision_ref evidence_type "
            "source_ref run_id switched_at old_version active_version migration recovery_ref "
            "affected_results next_task " + _CLOCK, exact=True)
    _texts(event, "source_ref run_id decision_ref")
    _clock(event, _time(ctx["as_of"]))
    action, at = event["action"], _time(event["switched_at"])
    _require(action in ("adopt", "disable", "retire"), "UNKNOWN_ACTION")
    ready = _verify_transition(ctx, proposal, verification, shadow, recovery, trusted, action)
    terms = proposal["terms"]
    old, new = proposal["change"]["current_version"], proposal["candidate"]["version"]
    _require(ready <= at <= _time(event["published_at"])
             and _time(terms["window_start"]) <= at < _time(terms["window_end"]), "CUTOVER_WINDOW")
    _require(event["old_version"] == old and event["proposal_digest"] == proposal["proposal_digest"]
             and event["verification_digest"] == digest(verification)
             and event["evidence_type"] == verification["evidence_type"]
             and event["run_id"] != verification["run_id"]
             and event["source_ref"] != verification["source_ref"], "CUTOVER_BINDING")
    version = digest([proposal["proposal_digest"], digest(verification)])
    decision = _decision(ctx, terms, version, decisions, trusted, action, ready, at, 0)
    _require(decision["status"] == "applicable" and decision["source_ref"] == event["decision_ref"]
             and (proposal["decision"] is None
                  or decision["source_ref"] != proposal["decision"]["source_ref"]),
             "SEPARATE_DECISION_REQUIRED")
    results = {}
    _require(type(event["affected_results"]) is list, "HISTORY_REQUIRED")
    for row in event["affected_results"]:
        _fields(row, "result_id version source_ref created_at", exact=True)
        _texts(row, "result_id source_ref")
        _require(row["result_id"] not in results and row["version"] == old
                 and _time(row["created_at"]) < at, "OLD_RESULT_CONFLICT")
        results[row["result_id"]] = row
    active, task = event["active_version"], event["next_task"]
    if action != "adopt":
        _require(event["migration"] == "not_applicable" and active is None and task is None,
                 "STILL_ACTIVE")
        _text(event["recovery_ref"])
        outcome = "disabled" if action == "disable" else "retired"
    elif event["migration"] == "failed":
        _require(task is None, "TASK_AFTER_FAILURE")
        outcome = "stop_required"
        if event["recovery_ref"] is not None:
            _text(event["recovery_ref"])
            if active == old and recovery["rollback_verified"]:
                outcome = "rolled_back"
            elif active is None:
                outcome = "disabled"
    else:
        _require(event["migration"] == "passed" and active == new and event["recovery_ref"] is None,
                 "MIGRATION_UNPROVEN")
        _fields(task, "task_id run_id version started_at source_ref proposal_digest evidence_type "
                + _CLOCK, exact=True)
        _pin(trusted, "usage", task)
        _texts(task, "task_id source_ref run_id")
        _clock(task, _time(event["published_at"]))
        _require(task["version"] == new and task["proposal_digest"] == proposal["proposal_digest"]
                 and task["evidence_type"] == event["evidence_type"] and task["task_id"] != shadow["task_id"]
                 and at <= _time(task["started_at"]) <= _time(task["published_at"]), "NEW_TASK_CONFLICT")
        _unique([task["source_ref"], event["source_ref"], verification["source_ref"],
                 shadow["evidence_ref"], proposal["validation_ref"], decision["source_ref"]])
        _unique([task["run_id"], event["run_id"], verification["run_id"],
                 proposal["validation_run"], *shadow["run_ids"]])
        outcome = "adopted"
    real = event["evidence_type"] == "real"
    status = "stop_required" if outcome == "stop_required" else "observed" if real else "rehearsal"
    return _report(ctx, "transition", status, outcome=outcome, decision=decision, event=event,
                   old_results=results, verification_ref=verification["source_ref"],
                   rollback_plan=terms["rollback_plan"], disable_plan=terms["disable_plan"],
                   real_adoption_evidenced=real and outcome == "adopted", effect="none")
