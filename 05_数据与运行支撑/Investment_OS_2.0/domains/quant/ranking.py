"""S04-01..05. Pure, single-decision ranking. No reads, publication or execution.

The host pins the plan (including independent SHA-256 references), current 01
eligibility snapshot and reconciled held IDs. Hashes identify content, they
do not authenticate producers. FactorScore and ResearchCard are 00 data
projections. Use decimal strings, timezone-aware timestamps and permanent IDs.
Malformed, conflicting and stale evidence raises ValueError. A missing batch
is a business outcome, never an instruction to liquidate.
"""
from collections import defaultdict
from copy import deepcopy
from decimal import Context, Decimal, localcontext
from itertools import groupby
import re
from zoneinfo import ZoneInfo

from domains.control import contracts
from domains.control.contracts import _require, _text, _time, digest
from domains.data_support.universe import build_universe_snapshot, market_session, security_master
from domains.investment.policy import MODES, PATHS


def _number(value):
    _require(isinstance(value, str) and re.fullmatch(r"-?(?:0|[1-9]\d{0,17})(?:\.\d{1,18})?", value, re.ASCII),
             "INVALID_DECIMAL")
    return Decimal(value)


def _fields(obj, names, reason):
    _require(type(obj) is dict and set(obj) == set(names.split()), reason)


def _visible(row, cutoff):
    _require(row.get("verified", True) is True, "UNVERIFIED_SOURCE")
    if "published_at" in row:
        _require(_time(row["published_at"]) <= _time(row["available_at"]), "INVALID_SOURCE_CLOCK")
    _require(_time(row["available_at"]) <= _time(row["received_at"])
             <= _time(row["processed_at"]) <= cutoff, "NOT_AVAILABLE")


def execution_window(calendar, *, decision_at, valid_until, rebalance, requested_at=None):
    """First strictly later XNAS open/close. Missing dates are not holidays.

    calendar is one pinned D09-06 release, with explicit closed_dates.
    valid_until is exclusive. requested_at, if supplied, must be that auction.
    """
    decision = _time(decision_at)
    _require(rebalance in ("open", "close"), "MISSING_CONFIG: rebalance")
    _require(isinstance(calendar, dict) and calendar.get("market") == "XNAS"
             and calendar.get("timezone") == "America/New_York", "MISSING_CALENDAR")
    try:
        day = decision.astimezone(ZoneInfo(calendar["timezone"])).date().isoformat()
        _visible(calendar, decision)
        _text(calendar["version"])
        for later in (False, True):
            result = market_session([calendar], "XNAS", day, as_of=decision_at,
                                    next_session=later, replay=True)
            _require(result["status"] != "unknown", result["reason"])
            session = result["session"]
            if session and _time(session[rebalance]) > decision:
                break
        else:
            raise ValueError("NO_ALLOWED_SESSION")
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("INVALID_CALENDAR") from exc
    auction = _time(session[rebalance])
    _require(auction < _time(valid_until), "EXPIRED_BEFORE_EXECUTION")
    _require(requested_at is None or _time(requested_at) == auction, "EXECUTION_NOT_ALLOWED")
    return dict(session_date=session["date"], half_day=session["half_day"],
                calendar_version=calendar["version"], earliest_execution_at=session[rebalance],
                session_close=session["close"], valid_until=valid_until, rebalance=rebalance)


def _master(rows, at):
    master = security_master(rows, at, replay=True)
    _require(not master["issues"], "AMBIGUOUS_MAPPING: " + str(master["issues"][:1]))
    index = {}
    for row in master["records"]:
        sid = _text(row["security_id"])
        identity = (row["market"], row["asset_type"], _text(row["symbol"]))
        _require(index.setdefault(sid, identity) == identity, "AMBIGUOUS_MAPPING")
    return index


def _universe(market, at):
    scope = market["scope"]
    _require(scope["market"] == "XNAS" and scope["asset_types"] == ["common_stock"]
             and all(scope.get(field) is True for field in ("candidate_set_complete", "historical",
                     "member_history_complete", "delisting_history_complete", "verified")),
             "UNSUPPORTED_OR_INCOMPLETE_SCOPE")
    _text(scope["evidence_ref"])
    cutoff = _time(at)
    _visible(scope, cutoff)
    for records in (market["mappings"], market["history"]["records"]):
        _require(type(records) is list, "INVALID_HISTORY")
        seen = set()
        stable = {}
        for row in records:
            if _time(row["processed_at"]) > cutoff:
                continue
            _visible(row, cutoff)
            key = tuple(_text(row[k]) for k in ("source", "record_id", "version"))
            _require(key not in seen, "DUPLICATE_OR_REVISED_RECORD")
            seen.add(key)
            sid = _text(row["security_id"])
            _require(stable.setdefault(key[:2], sid) == sid, "IDENTITY_REVISION")
    snapshot = build_universe_snapshot(market["history"], scope, at, replay=True)
    current = _master(market["mappings"], at)
    excluded = {row["security_id"]: row["reason"] for row in snapshot["excluded"]}
    review = {row["security_id"]: row["reason"] for row in snapshot["unknown"]}
    symbols = {}
    for sid in scope["candidate_ids"]:
        _text(sid)
        if sid not in current:
            review[sid] = "no_visible_mapping"
        elif current[sid][:2] != ("XNAS", "common_stock"):
            excluded[sid] = "outside_scope"
        elif sid not in excluded and sid not in review:
            symbols[sid] = current[sid][2]
    return snapshot, symbols, excluded, review


def _cards(plan, research, cutoff, auction, review):
    _fields(research, "as_of source_ref complete cards", "MISSING_RESEARCH")
    _require(research["complete"] is True and _time(research["as_of"]) == cutoff
             and digest(research) == plan["research_sha256"], "RESEARCH_REVISION_OR_GAP")
    _text(research["source_ref"])
    cards = {}
    seen, judgments = set(), set()
    _require(type(research["cards"]) is list, "INVALID_RESEARCH")
    for row in research["cards"]:
        _require("judgment_id" in row and "score_ref" not in row, "EXPECTED_UNSCORED_RESEARCH_CARD")
        contracts._validate_data("ResearchCard", row, cutoff)
        sid = row["instrument_id"]
        _require(row["strategy_id"] == plan["strategy_id"] and row["account_id"] == plan["account_id"]
                 and row["path"] == plan["path"], "RESEARCH_SCOPE")
        _require(sid not in seen and row["judgment_id"] not in judgments, "DUPLICATE_CARD")
        seen.add(sid)
        judgments.add(row["judgment_id"])
        if row["decision"] != "candidate":
            review[sid] = "research_" + row["decision"]
        elif _time(row["valid_until"]) <= auction:
            review[sid] = "judgment_expires_before_execution"
        else:
            cards[sid] = row
    return cards


def _receive(plan, market, snapshot, batches, cutoff, auction):
    """Match signed-off manifests. Rows explicitly cover the roster, including gaps."""
    specs = plan["factors"]
    _require(type(batches) in (list, tuple), "INVALID_BATCH_LIST")
    _text(plan["period_id"])
    _text(plan["horizon"])
    _require(type(specs) is list and specs and plan["fusion"] in ("weighted_sum", "percentile")
             and plan["missing"] == "exclude", "MISSING_CONFIG: fusion")
    expected = {}
    weights = {}
    for spec in specs:
        _fields(spec, "batch_id factor_id definition_version weight sha256", "MISSING_CONFIG: factor")
        key, factor = _text(spec["batch_id"]), _text(spec["factor_id"])
        _text(spec["definition_version"])
        contracts._hash(spec["sha256"])
        weight = _number(spec["weight"])
        _require(key not in expected and factor not in weights, "DUPLICATE_FACTOR")
        _require(weight > 0 and factor.upper() not in ("NATR", "NATR14"), "INVALID_RANK_FACTOR")
        expected[key], weights[factor] = spec, weight
    _require(sum(weights.values()) == 1, "INVALID_FACTOR_WEIGHTS")
    _require(plan["score_scope"] in ("roster", "eligible"), "MISSING_CONFIG: score_scope")
    if plan["score_scope"] == "eligible":
        roster = {r["security_id"] for r in snapshot["eligible"]}
    else:
        roster = set(market["scope"]["candidate_ids"])
    scores, gaps, statuses, clocks = {}, defaultdict(dict), {}, []
    mappings = {}
    scales = set()
    for batch in batches:
        _fields(batch, "batch_id factor_id definition_version period_id scope_version data_version "
                "program_version direction scale horizon complete_batch batch_status valid_score_count "
                "signal_available_at published_at received_at valid_until rows", "BATCH_SCHEMA")
        key = _text(batch["batch_id"])
        _require(key in expected, "UNEXPECTED_BATCH")
        spec = expected[key]
        _require(digest(batch) == spec["sha256"], "BATCH_CONTENT_CONFLICT: " + key)
        _require(key not in statuses, "DUPLICATE_BATCH")
        factor = _text(batch["factor_id"])
        _text(batch["program_version"])
        _require(factor == spec["factor_id"] and _text(batch["definition_version"]) == spec["definition_version"]
                 and _text(batch["period_id"]) == plan["period_id"]
                 and batch["scope_version"] == market["scope"]["version"]
                 and batch["data_version"] == market["scope"]["data_version"], "BATCH_VERSION")
        _require(_text(batch["horizon"]) == plan["horizon"], "INCOMPATIBLE_HORIZON")
        scales.add(_text(batch["scale"]))
        _require(batch["direction"] in ("higher", "lower"), "INVALID_DIRECTION")
        sign = 1 if batch["direction"] == "higher" else -1
        signal = batch["signal_available_at"]
        _require(_time(batch["published_at"]) <= _time(batch["received_at"])
                 <= _time(signal) <= cutoff, "FUTURE_OR_UNPROVEN_SCORE")
        _require(auction < _time(batch["valid_until"]), "EXPIRED_SCORE")
        clocks.append(batch["valid_until"])
        rows = batch["rows"]
        _require(batch["complete_batch"] is True and type(rows) is list
                 and type(batch["valid_score_count"]) is int, "INCOMPLETE_BATCH")
        seen, values = set(), {}
        if rows and signal not in mappings:
            mappings[signal] = _master(market["mappings"], signal)
        for row in rows:
            contracts._validate_data("FactorScore", row, cutoff)
            sid = row["instrument_id"]
            _require(sid in roster and sid not in seen, "DUPLICATE_OR_FOREIGN_SCORE")
            seen.add(sid)
            _require(_time(row["signal_available_at"]) == _time(signal), "SCORE_CLOCK_MISMATCH")
            if row["score"] is None:
                gaps[sid][factor] = row["missing_reason"]
                continue
            _require(sid in mappings[signal] and mappings[signal][sid][2] == row["symbol"],
                     "UNRESOLVED_SCORE_MAPPING: " + sid)
            values[sid] = sign * _number(row["score"])
        _require(not rows or seen == roster, "INCOMPLETE_ROSTER")
        if not rows:
            for sid in roster:
                gaps[sid][factor] = "complete_empty"
        state = "COMPLETE_NONEMPTY" if values else "NO_SCORES" if rows else "COMPLETE_EMPTY"
        _require(batch["batch_status"] == state and batch["valid_score_count"] == len(values),
                 "BATCH_COVERAGE")
        scores[factor], statuses[key] = values, state
    _require(plan["fusion"] == "percentile" or len(scales) <= 1, "INCOMPATIBLE_SCALE")
    for key in sorted(expected.keys() - statuses.keys()):
        statuses[key] = "MISSING_BATCH"
    return scores, weights, dict(gaps), statuses, clocks


def _percentiles(values, ids):
    """Ascending average rank / n, computed only on the common valid cross-section."""
    result = {}
    offset = 0
    for _, group in groupby(sorted(ids, key=values.get), key=values.get):
        tied = list(group)
        rank = Decimal(2 * offset + len(tied) + 1) / (2 * len(ids))
        result.update(dict.fromkeys(tied, rank))
        offset += len(tied)
    return result


def _rank(plan, market, held_ids, batches, research):
    route = plan["route"]
    k = plan["top_k"]
    _require(route in ("quant", "research", "joint") and type(k) is int and k > 0
             and plan["tie_break"] == "held_then_id" and plan["shortage"] == "cash",
             "MISSING_CONFIG: ranking")
    _require(plan["schema_version"] == contracts.VERSION, "SCHEMA_VERSION")
    _require(plan["mode"] in MODES and plan["path"] in PATHS and plan["currency"] == "USD",
             "UNSUPPORTED_SCOPE")
    for key in ("run_id", "account_id", "portfolio_id", "strategy_id", "config_id", "source_ref", "code_version"):
        _text(plan[key])
    at = plan["as_of"]
    cutoff = _time(at)
    _require(_time(plan["configured_at"]) <= cutoff, "FUTURE_CONFIG")
    _require(digest(market) == plan["market_sha256"], "MARKET_REVISION")
    held = {_text(sid) for sid in held_ids}
    _require(not isinstance(held_ids, str) and len(held) == len(held_ids), "DUPLICATE_HOLDING")
    window = execution_window(market["calendar"], decision_at=at, valid_until=plan["valid_until"],
                              rebalance=plan["rebalance"])
    auction = _time(window["earliest_execution_at"])
    snapshot, symbols, excluded, review = _universe(market, at)
    candidates = set(symbols)
    cards = {}
    if route != "quant":
        cards = _cards(plan, research, cutoff, auction, review)
        for sid in candidates - cards.keys():
            review.setdefault(sid, "no_current_candidate")
        candidates.intersection_update(cards)
    else:
        _require(research is None, "UNEXPECTED_RESEARCH")
    gaps, statuses, contributions, expiries = {}, {}, {}, [plan["valid_until"]]
    metadata = {}
    if route != "research":
        scores, weights, gaps, statuses, clocks = _receive(plan, market, snapshot, batches, cutoff, auction)
        metadata = {b["batch_id"]: {key: value for key, value in b.items() if key != "rows"} for b in batches}
        expiries.extend(clocks)
        if "MISSING_BATCH" in statuses.values():
            candidates.clear()
        for sid in candidates.intersection(gaps):
            review[sid] = "missing_score"
        candidates.difference_update(gaps)
        for factor, weight in weights.items():
            if not candidates:
                break
            values = scores[factor]
            if plan["fusion"] == "percentile":
                values = _percentiles(values, candidates)
            for sid in candidates:
                contributions.setdefault(sid, {})[factor] = weight * values[sid]
        totals = {sid: sum(parts.values()) for sid, parts in contributions.items()}
    else:
        _require(not batches, "UNEXPECTED_SCORES")
        order = plan["research_priority"]
        _require(isinstance(order, dict) and all(type(n) is int and n > 0 for n in order.values())
                 and candidates <= order.keys(), "MISSING_CONFIG: research_priority")
        totals = {sid: -Decimal(order[sid]) for sid in candidates}

    ranked = []
    ties = defaultdict(list)
    for sid in sorted(candidates, key=lambda s: (-totals[s], s not in held, s)):
        ties[totals[sid]].append(sid)
        row = dict(instrument_id=sid, symbol=symbols[sid], rank=len(ranked) + 1, held=sid in held,
                   score=format(totals[sid], "f") if route != "research" else None,
                   contributions={f: format(v, "f") for f, v in contributions.get(sid, {}).items()})
        if route != "quant":
            row["judgment"] = deepcopy(cards[sid])
            expiries.append(cards[sid]["valid_until"])
        if route == "research":
            row["priority"] = order[sid]
        ranked.append(row)
    window["valid_until"] = min(expiries, key=_time)
    if "MISSING_BATCH" in statuses.values():
        status = "MISSING_BATCH"
    elif "COMPLETE_EMPTY" in statuses.values():
        status = "COMPLETE_EMPTY"
    elif not ranked:
        status = "NO_CANDIDATES"
    else:
        status = "PARTIAL" if gaps or review else "RANKED"
    return dict(status=status, plan=deepcopy(plan), universe_sha256=snapshot["snapshot_sha256"], window=window,
                coverage=snapshot["coverage"], batch_metadata=metadata,
                held_ids=sorted(held), batches=statuses, missing=gaps, excluded=excluded, review=review,
                ranked=ranked, selected=[r["instrument_id"] for r in ranked[:k]],
                ties=[group for group in ties.values() if len(group) > 1],
                vacancies=max(0, k - len(ranked)), execution_eligible=False)


def rank_candidates(plan, market, *, held_ids, batches=(), research=None):
    """Return all ranked IDs, top K, empty seats, coverage, exclusions and timing.

    market = {scope, history, mappings, calendar} from data_support.universe.
    plan pins market_sha256, cutoff (as_of), account/strategy/config/run and
    top_k, tie_break=held_then_id, shortage=cash, rebalance=open|close.
    quant/joint: plan.factors pin batch_id, factor_id, definition_version,
    weight and sha256 for each complete FactorScore batch. score_scope is
    'roster' or 'eligible' (all eligible IDs, before filtering on cards).
    direction refers to the supplied values. Already oriented read_scores
    values must use 'higher'. Nulls require missing_reason. A nonempty
    all-null roster is NO_SCORES, distinct from an attested empty list.
    research/joint: research_sha256 pins the complete as-of active
    ResearchCard projection from 01, before score attachment.
    research_priority uses lower positive numbers first, no synthetic score.
    """
    try:
        with localcontext(Context(prec=64)):
            return _rank(plan, market, held_ids, batches, research)
    except KeyError as exc:
        raise ValueError(f"MISSING_CONFIG_OR_EVIDENCE: {exc}") from exc
    except (TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("INVALID_RANK_INPUT") from exc
