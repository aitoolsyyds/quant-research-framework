"""F03-05..07. Descriptive, gross research diagnostics and independent receipts.

Pure JSON-in/JSON-out. Host authenticates the frozen rules, input manifests,
external review records and access history. No experiment or trading entry point.
"""
from collections import Counter
from decimal import Decimal, localcontext
from statistics import mean, pstdev

from domains.control.contracts import _fields, _text, digest
from domains.data_support import point_in_time as pit
from .factors import _CONTEXT, _check, _header, _ranks, _seal, _snapshot, read_scores


def _aligned(batch, labels):
    _check(labels, "labels")
    if (labels["batch_digest"] != batch["sha256"] or labels["rows"].keys() != batch["members"].keys()
            or labels["signal_available_at"] != batch["as_of"]
            or labels["horizon"] != batch["definition"]["horizon"]):
        raise ValueError("label scope or revision mismatch")
    return labels["rows"]


def _correlation(x, y):
    mx, my = mean(x.values()), mean(y.values())
    px, py = {k: v-mx for k, v in x.items()}, {k: v-my for k, v in y.items()}
    xx, yy = sum(v*v for v in px.values()), sum(v*v for v in py.values())
    if not xx or not yy:
        return None
    return float(sum(v*py[k] for k, v in px.items()) / (xx*yy).sqrt())


def _rules(rules):
    _fields(rules, "version group_count tie_policy primary_metric min_scores min_pairs min_coverage min_group_labels".split())
    _text(rules["version"])
    for field in ("group_count", "min_scores", "min_pairs", "min_group_labels"):
        if type(rules[field]) is not int or rules[field] < (1 if field == "min_group_labels" else 2):
            raise ValueError("invalid sample or grouping rule")
    if (rules["primary_metric"] not in ("ic", "rank_ic", "gross_spread")
            or rules["tie_policy"] not in ("block_spread", "disclose_split")
            or not 0 <= pit._number(rules["min_coverage"]) <= 1):
        raise ValueError("unsupported evaluation rules")


def _groups(scores, members, returns, rules):
    count = rules["group_count"]
    ordered = sorted(scores, key=lambda k: (scores[k], k))
    if len(ordered) < count:
        return [], False
    buckets = [[] for _ in range(count)]
    for i, sid in enumerate(ordered):
        buckets[i*count // len(ordered)].append(sid)
    split = any(scores[left[-1]] == scores[right[0]] for left, right in zip(buckets, buckets[1:]))
    groups = []
    for i, ids in enumerate(buckets, 1):
        observed = [returns[sid] for sid in ids if sid in returns]
        sectors = Counter(members[sid]["sector"] or "unknown" for sid in ids)
        groups.append(dict(group=i, members=ids, labeled_count=len(observed),
                           sector_weights={k: v/len(ids) for k, v in sectors.items()},
                           gross_return=str(mean(observed)) if len(observed) >= rules["min_group_labels"] else None))
    return groups, split


def evaluate_period(batch, labels, *, rules, previous=None):
    """Equal-count groups formed on scores alone. Turnover = new top names / current top count.

    Rules specify version, group_count, tie_policy, primary_metric, min_scores,
    min_pairs, min_coverage and min_group_labels. IC is Pearson, RankIC uses
    average ranks. Values and spreads are decimal gross returns, never net P&L.
    """
    _rules(rules)
    rows = read_scores(batch, at=batch["as_of"], expected_sha256=batch["sha256"])
    answers = _aligned(batch, labels)
    scores = {r["instrument_id"]: Decimal(r["score"]) for r in rows if r["score"] is not None}
    returns = {k: pit._number(r["forward_return"]) for k, r in answers.items() if r["status"] == "valid"}
    x = {k: v for k, v in scores.items() if k in returns}
    y = {k: returns[k] for k in x}
    recipe = digest([batch["definition"]["sha256"], batch["cleaning"], batch["code_version"],
                     batch["universe_version"], labels["policy_id"], rules])
    if previous is not None:
        _check(previous, "evaluation")
        if (previous["recipe"] != recipe or pit._time(previous["signal_available_at"]) >= pit._time(batch["as_of"])
                or previous["batch_id"] == batch["batch_id"]):
            raise ValueError("inconsistent or out-of-order prior period")
    with localcontext(_CONTEXT):
        groups, split = _groups(scores, batch["members"], returns, rules)
        coverage = Decimal(len(x))/len(scores) if scores else None
        status = "computed"
        if (len(scores) < rules["min_scores"] or len(x) < rules["min_pairs"]
                or coverage < pit._number(rules["min_coverage"])):
            status = "insufficient_coverage"
        elif len(set(x.values())) < 2 or len(set(y.values())) < 2:
            status = "constant_input"
        ic = rank_ic = None
        if status == "computed":
            ic, rank_ic = _correlation(x, y), _correlation(_ranks(x), _ranks(y))
        spread_status = status
        if not groups or any(g["gross_return"] is None for g in groups):
            spread_status = "undersized_group"
        elif split and rules["tie_policy"] == "block_spread":
            spread_status = "tie_split"
        spread = None
        if spread_status == "computed":
            spread = str(Decimal(groups[-1]["gross_return"]) - Decimal(groups[0]["gross_return"]))
        baseline = str(mean(returns.values())) if returns else None
        paired_baseline = str(mean(y.values())) if y else None
    turnover = None
    if groups and previous and previous["groups"]:
        new = set(groups[-1]["members"]) - set(previous["groups"][-1]["members"])
        turnover = len(new) / len(groups[-1]["members"])
    samples = [dict(instrument_id=k, score=str(v), forward_return=str(y[k]),
                    entry_at=answers[k]["entry_at"], exit_at=answers[k]["exit_at"],
                    label_known_at=answers[k]["label_known_at"]) for k, v in x.items()]
    return _seal(kind="evaluation", **_header(batch, labels["as_of"]), batch_id=batch["batch_id"],
                 batch_digest=batch["sha256"], label_digest=labels["sha256"], recipe=recipe,
                 signal_available_at=batch["as_of"], rules=rules, samples=samples,
                 coverage=dict(eligible=len(answers), scored=len(scores), paired=len(x),
                               label_coverage=float(coverage) if coverage is not None else None),
                 label_gaps={k: r["status"] for k, r in answers.items() if k not in returns},
                 groups=groups, tie_split=split, membership_change=turnover,
                 ic=ic, rank_ic=rank_ic, ic_status=status, gross_spread=spread, spread_status=spread_status,
                 eligible_baseline=baseline, paired_baseline=paired_baseline,
                 limits=batch["limits"] + ["gross_only", "descriptive_only"], net_value="unverified")


def _trials(plan, attempts, start, now):
    expected = plan.get("trial_ids")
    if type(expected) is not list or not expected or len({_text(k) for k in expected}) != len(expected):
        raise ValueError("missing or duplicate planned trials")
    final_id = _text(plan.get("test_trial_id"))
    if final_id not in expected:
        raise ValueError("final trial not frozen")
    seen, finals, limits, sensitivity = set(), [], [], {}
    for a in attempts:
        trial = _text(a.get("trial_id"))
        if trial in seen:
            raise ValueError("duplicate trial")
        seen.add(trial)
        _text(a.get("source_ref"))
        at = pit._time(a.get("at"))
        if at > now or at < pit._time(plan["frozen_at"]):
            raise ValueError("attempt outside frozen audit window")
        if a.get("sample") not in ("training", "validation", "test") or type(a.get("tuned")) is not bool:
            raise ValueError("unknown sample or tuning history")
        if a["sample"] == "test":
            if at < start:
                raise ValueError("test result before test period")
            finals.append(at)
            if trial != final_id or a.get("failure") is not None:
                limits.append("unexpected_or_failed_test")
            if a["tuned"]:
                limits.append("test_used_for_tuning")
        elif at > pit._time(plan["fit_at"]) and a["tuned"]:
            limits.append("late_tuning")
        if a.get("failure") is not None:
            _text(a["failure"])
            if a.get("value") is not None:
                raise ValueError("failed trial cannot supply a result")
        elif a["sample"] != "test":
            sensitivity[trial] = str(pit._number(a.get("value")))
        if trial not in expected:
            limits.append("unplanned_trial")
    if set(expected) - seen:
        limits.append("incomplete_attempt_log")
    if (plan.get("untouched") is not True or not pit._text(plan.get("access_evidence_ref"))
            or plan.get("log_complete") is not True):
        limits.append("independence_unproven")
    if len(finals) != 1:
        limits.append("repeated_or_missing_test")
    return sensitivity, limits, min(finals) if finals else None


def review_holdout(periods, plan, attempts, *, as_of):
    """Purge training labels at/after the boundary or not known by fit_at.

    periods contains evaluate_period outputs with one frozen recipe. Intervals
    are [train_start, test_start) and [test_start, test_end). The host attests
    to the access log and locks the evaluation recipe before examining results.
    Test statistics are descriptive. The range is not a confidence interval.
    """
    now = pit._time(as_of)
    _text(plan.get("source_ref"))
    _text(plan.get("version"))
    frozen, begin, fit, boundary, end = [pit._time(plan.get(k)) for k in
                                        ("frozen_at", "train_start", "fit_at", "test_start", "test_end")]
    if not (begin < fit <= boundary < end and frozen <= fit and fit <= now):
        raise ValueError("invalid chronological split")
    attempts = list(attempts)
    sensitivity, limits, first_view = _trials(plan, attempts, boundary, now)
    expected = plan.get("test_signals")
    if type(expected) is not list or not expected:
        raise ValueError("missing frozen test schedule")
    expected_times = {pit._time(t) for t in expected}
    if len(expected_times) != len(expected) or not all(boundary <= t < end for t in expected_times):
        raise ValueError("invalid frozen test schedule")
    if now < end:
        limits.append("test_incomplete")
    if not periods:
        raise ValueError("missing period evidence")
    accepted, excluded, tests, seen, batches = [], [], [], set(), set()
    for p in periods:
        _check(p, "evaluation")
        signal = pit._time(p["signal_available_at"])
        if (p["recipe"] != plan.get("recipe") or signal in seen or p["batch_id"] in batches or not begin <= signal < end
                or pit._time(p["as_of"]) > now):
            raise ValueError("duplicate, future or out-of-scope period")
        seen.add(signal)
        batches.add(p["batch_id"])
        limits.extend(x for x in p["limits"] if x not in ("gross_only", "descriptive_only"))
        metric = p["rules"]["primary_metric"]
        if signal >= boundary:
            if signal not in expected_times:
                raise ValueError("unplanned test period")
            if first_view is not None and pit._time(p["as_of"]) > first_view:
                limits.append("test_view_before_evidence")
            crossed = any(pit._time(r["exit_at"]) >= end for r in p["samples"])
            if crossed:
                limits.append("test_label_crosses_end")
            tests.append(dict(batch_id=p["batch_id"], signal=p["signal_available_at"],
                              batch_digest=p["batch_digest"], label_digest=p["label_digest"],
                              value=None if crossed else p[metric], evidence=p["sha256"]))
            if p[metric] is None:
                limits.append("uncomputable_test_period")
            continue
        for row in p["samples"]:
            finish = pit._time(row["exit_at"])
            known = pit._time(row["label_known_at"])
            candidate = dict(batch_id=p["batch_id"], instrument_id=row["instrument_id"], score=row["score"])
            if finish >= boundary:
                excluded.append(dict(candidate, reason="overlap"))
            elif known > fit:
                excluded.append(dict(candidate, reason="label_not_known_at_fit"))
            else:
                accepted.append(candidate)
    if not accepted or not tests:
        limits.append("missing_training_or_test")
    if expected_times - seen:
        limits.append("missing_test_period")
    with localcontext(_CONTEXT):
        # One frozen transform. Test rows cannot influence either fitted statistic.
        train = [pit._number(a["score"]) for a in accepted]
        fitted = dict(mean=str(mean(train)), std=str(pstdev(train))) if train else None
        values = [pit._number(t["value"]) for t in tests if t["value"] is not None]
        summary = (dict(mean=str(mean(values)), observed_range=[str(min(values)), str(max(values))])
                   if values else None)
    return _seal(kind="holdout", **_header(periods[0], as_of), plan=plan, attempts=attempts,
                 evidence=[p["sha256"] for p in periods], training=accepted, excluded=excluded,
                 training_fit=fitted, test=tests, primary_metric=metric, test_summary=summary,
                 sensitivity=sensitivity, limits=sorted(set(limits)),
                 status="exploratory" if limits else "held_out", requires_new_test=bool(limits))


_CHECKS = ("calculation", "incremental", "net_value", "receipt", "adoption")


def review_handoff(batch, *, as_of, labels=None, holdout=None, evidence=()):
    """Record authenticated independent D09 attestations, keyed by check name.

    Every visible check binds the exact score digest and supplies status and
    reason. A positive calculation needs all scored IDs, incremental needs an
    independent holdout and the exact labels, net_value an explicit cost policy,
    receipt a consumer, and adoption an external human decision reference.
    This diagnostic never grants permission to use a factor.
    """
    rows = read_scores(batch, at=batch["as_of"], expected_sha256=batch["sha256"])
    now = pit._time(as_of)
    if now < pit._time(batch["as_of"]):
        raise ValueError("review before batch")
    scored = {r["instrument_id"] for r in rows if r["score"] is not None}
    gaps = {sid: "not_supplied" for sid in sorted(scored)}
    if labels is not None:
        results = _aligned(batch, labels)
        if pit._time(labels["as_of"]) > now:
            raise ValueError("future labels")
        gaps = {k: v["status"] for k, v in results.items() if k in scored and v["status"] != "valid"}
    records, issues, snapshot = _snapshot(evidence, _CHECKS, as_of, batch["replay"])
    checks = {k: dict(status="unverified", reasons=issues.get(k, ["no_visible_evidence"])) for k in _CHECKS}
    for name, record in records.items():
        data = record["data"]
        if (data.get("batch_digest") != batch["sha256"] or data.get("status") not in ("pass", "fail")
                or pit._time(record["published_at"]) < pit._time(batch["as_of"])):
            raise ValueError("review evidence mismatch")
        _text(data.get("reason"))
        if data["status"] == "pass":
            if name == "calculation" and (not scored or data.get("scored_ids") != sorted(scored)):
                raise ValueError("incomplete independent recalculation")
            if name == "incremental":
                _check(holdout, "holdout")
                if (labels is None or not scored or len(gaps) == len(scored)
                        or data.get("holdout_digest") != holdout["sha256"] or holdout["status"] != "held_out"
                        or pit._time(record["published_at"]) < pit._time(holdout["as_of"])
                        or not any(t["batch_digest"] == batch["sha256"] and t["label_digest"] == labels["sha256"]
                                   for t in holdout["test"])):
                    raise ValueError("unverified out-of-sample increment")
            required = {"calculation": "independent_ref", "incremental": "baseline_ref",
                        "net_value": "cost_policy", "receipt": "consumer_ref", "adoption": "human_decision_ref"}
            _text(data.get(required[name]))
        checks[name] = dict(status=data["status"], reason=data["reason"], evidence_ref=record["evidence_ref"],
                            revision=record["revision"], data=data)
    complete = (batch["status"] == "complete" and not gaps and all(c["status"] == "pass" for c in checks.values()))
    return _seal(kind="handoff", **_header(batch, as_of), batch_digest=batch["sha256"],
                 scope=batch["definition"]["scope"], formula_version=batch["definition"]["formula_version"],
                 code_version=batch["code_version"], valid_until=batch["valid_until"],
                 coverage=batch["coverage"], limits=batch["limits"], label_gaps=gaps, checks=checks,
                 snapshot_id=snapshot, disposition="all_checks_evidenced" if complete else "not_established")
