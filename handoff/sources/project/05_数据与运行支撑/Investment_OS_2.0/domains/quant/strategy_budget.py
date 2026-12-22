"""S04-X01..03. Read-only, two-strategy research contracts.

The host supplies authenticated, complete, immutable snapshots and holds the
request_id -> input_sha256 index across calls. request.inputs_sha256 pins the
ordered input list via domains.control.contracts.digest, independently of the
received payloads. A digest checks integrity only. Versions are positive integers.
All packets are scoped by account_id, mode and currency. source_ref identifies
the exact revision. Clocks are offset ISO instants, validity is half-open.
USD amounts are integer cents, positions whole shares, scores/rates decimal
strings. Invalid input raises ValueError. No persistence or execution.
"""
import re
from decimal import Context, Decimal, localcontext

from domains.control.contracts import _hash, _require, _text as _id, digest
from domains.control.tasks import _stamp
from domains.investment.policy import MODES, PATHS


def _fields(row, names, *, optional=None):
    _require(type(row) is dict, "RECORD_REQUIRED")
    missing = set(names.split()) - row.keys()
    if missing:
        raise ValueError("MISSING " + ", ".join(sorted(missing)))
    if optional is not None:
        _require(row.keys() <= set((names + " " + optional).split()), "UNSUPPORTED_FIELDS")


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_UNITS")
    return value


def _number(value):
    _require(type(value) is str and re.fullmatch(r"-?[0-9]{1,12}(?:\.[0-9]{1,12})?", value),
             "INVALID_DECIMAL")
    return Decimal(value)


def _decimal_text(value):
    return format(value.normalize(), "f")


def _scope(request):
    _fields(request, "request_id account_id mode currency decision_at policy_ref snapshot_id inputs_sha256",
            optional="earliest_execution_at")
    for key in ("request_id", "account_id", "policy_ref", "snapshot_id"):
        _id(request[key])
    _require(request["mode"] in MODES and request["currency"] == "USD", "UNSUPPORTED_SCOPE")
    _require(request["policy_ref"] != request["snapshot_id"], "DUPLICATE_SOURCE")
    return _stamp(request["decision_at"])


def _packet(row, request, cutoff, status, fields, optional=""):
    _fields(row, "account_id currency mode source_ref version status published_at available_at "
                 "read_at expires_at " + fields, optional=optional)
    _require(all(row[k] == request[k] for k in ("account_id", "mode", "currency")), "SCOPE_MISMATCH")
    _id(row["source_ref"])
    _units(row["version"], 1)
    _require(row["status"] == status, "SOURCE_NOT_READY")
    _require(_stamp(row["published_at"]) <= _stamp(row["available_at"]) <= _stamp(row["read_at"])
             <= cutoff < _stamp(row["expires_at"]), "SOURCE_TIME")
    return row["source_ref"]


def _result(request, *sources):
    _require(request["inputs_sha256"] == digest(list(sources)), "INPUT_REVISION_CONFLICT")
    return {"request": dict(request), "input_sha256": digest([request, *sources]),
            "code_version": "S04-X/1", "execution_eligible": False}


def plan_budget(request, *, portal, account, strategies):
    """Combine two final target books. available_cents is deployable total
    capital including holdings, not free cash. cash_cents includes freezes.
    Portal allocation is 'equal_long_short' or explicit cents by strategy.
    All current and desired securities must be present, even at zero.
    Pin [portal, account, strategies]. Each strategy supplies actual cash
    and positions by instrument_id with actual, target, reason.
    """
    cutoff = _scope(request)
    config = _packet(portal, request, cutoff, "effective",
                     "total_cents reserve_cents allocation members max_instrument_cents",
                     "allocation_rule transfer_rule_ref membership_sha256")
    if "membership_sha256" in portal:
        _hash(portal["membership_sha256"])
    snapshot = _packet(account, request, cutoff, "reconciled",
                       "available_cents cash_cents frozen_cents positions prices_cents", "pending")
    _require(config == request["policy_ref"] and snapshot == request["snapshot_id"], "STALE_BINDING")
    members = portal["members"]
    _require(type(members) is dict and len(members) == 2 and type(strategies) is list
             and len(strategies) == 2, "TWO_STRATEGIES_REQUIRED")
    for sid, member in members.items():
        _id(sid)
        _fields(member, "portfolio_id path max_exposure_cents max_instrument_cents", optional="")
        _id(member["portfolio_id"])
        _require(member["path"] in PATHS, "UNKNOWN_PATH")
    _require(len({m["portfolio_id"] for m in members.values()}) == 2 and
             {m["path"] for m in members.values()} == set(PATHS), "DUPLICATE_MEMBER")

    total = _units(portal["total_cents"], 1)
    reserve = _units(portal["reserve_cents"])
    available = _units(account["available_cents"])
    cash = _units(account["cash_cents"])
    _require(_units(account["frozen_cents"]) <= cash, "FROZEN_EXCEEDS_CASH")
    prices, actual = account["prices_cents"], account["positions"]
    _require(type(prices) is dict and type(actual) is dict and prices.keys() == actual.keys(),
             "MISSING_MARK_OR_POSITION")
    nav = cash + sum(_units(prices[_id(i)], 1) * _units(q) for i, q in actual.items())
    _require(available <= nav, "CAPACITY_EXCEEDS_NAV")
    limits = portal["allocation"]
    if limits == "equal_long_short":
        limits = {s: max(0, total - reserve) // 2 for s in members}
    _require(type(limits) is dict and limits.keys() == members.keys(), "ALLOCATION_REQUIRED")
    allocated = sum(_units(v) for v in limits.values())
    conflicts = []
    if allocated + reserve > total:
        conflicts.append("PORTAL_LIMIT")
    if allocated + reserve > available:
        conflicts.append("ACCOUNT_LIMIT")

    books, holdings, seen = {}, {}, {config, snapshot}
    for row in strategies:
        ref = _packet(row, request, cutoff, "valid",
                      "strategy_id portfolio_id policy_ref snapshot_id cash_cents positions")
        sid = _id(row["strategy_id"])
        _require(ref not in seen and sid not in books, "DUPLICATE_STRATEGY_OR_SOURCE")
        seen.add(ref)
        _require(sid in members and row["portfolio_id"] == members[sid]["portfolio_id"]
                 and row["policy_ref"] == config and row["snapshot_id"] == snapshot, "STRATEGY_BINDING")
        _require(max(_stamp(portal["read_at"]), _stamp(account["read_at"])) <= _stamp(row["published_at"]),
                 "TARGET_PRECEDES_INPUT")
        member = members[sid]
        cap = _units(member["max_instrument_cents"])
        gross = _units(member["max_exposure_cents"])
        _require(type(row["positions"]) is dict, "POSITIONS_REQUIRED")
        positions, invested = {}, 0
        for instrument, leg in row["positions"].items():
            _require(_id(instrument) in actual, "UNBOUND_INSTRUMENT")
            _fields(leg, "actual target reason", optional="")
            held, target = _units(leg["actual"]), _units(leg["target"])
            amount = prices[instrument] * target
            invested += amount
            if amount > cap:
                conflicts.append(f"STRATEGY_CONCENTRATION:{sid}:{instrument}")
            positions[instrument] = {"actual": held, "target": target, "reason": _id(leg["reason"])}
            item = holdings.setdefault(instrument, {"actual": 0, "target": 0, "amount_cents": 0, "owners": []})
            item["actual"] += held
            item["target"] += target
            item["amount_cents"] += amount
            if target:
                item["owners"].append(sid)
        if invested > limits[sid] or invested > gross:
            conflicts.append(f"STRATEGY_LIMIT:{sid}")
        books[sid] = {"portfolio_id": row["portfolio_id"], "path": member["path"], "source_ref": ref,
                      "version": row["version"], "positions": positions, "cash_cents": _units(row["cash_cents"]),
                      "budget_cents": limits[sid], "invested_cents": invested,
                      "target_cash_cents": limits[sid] - invested}

    _require({i: h["actual"] for i, h in holdings.items()} == actual, "HOLDINGS_MISMATCH")
    _require(sum(b["cash_cents"] for b in books.values()) == cash, "CASH_MISMATCH")
    shared_cap = _units(portal["max_instrument_cents"])
    for i, h in holdings.items():
        if h["amount_cents"] > shared_cap:
            conflicts.append(f"ACCOUNT_CONCENTRATION:{i}")
    proposed = sum(h["amount_cents"] for h in holdings.values())
    return {**_result(request, portal, account, strategies),
            "status": "conflict" if conflicts else "ok", "conflicts": conflicts,
            "strategies": books, "nav_cents": nav, "available_cents": available,
            "portal_limit_cents": total, "outside_budget_cents": nav - min(total, available),
            "unallocated_cents": min(total, available) - allocated, "reserved_cents": reserve,
            "overlap": {i: h for i, h in holdings.items() if len(h["owners"]) > 1},
            "account_target": None if conflicts else {
                "positions": holdings, "cash_cents": nav - proposed, "invested_cents": proposed},
            "pending_review": ["correlation", "industry", "turnover", "liquidity"]}


def _view_heads(history, cutoff):
    """Consume the append-only S01-10 history visible to this run, not just active rows."""
    _require(type(history) is list, "VIEW_HISTORY_REQUIRED")
    heads = {}
    for row in history:
        _fields(row, "record_id version instrument_id horizon available_at recorded_at source")
        key = _id(row["record_id"])
        _fields(row["source"], "source version locator")
        for field in ("source", "version", "locator"):
            _id(row["source"][field])
        version = _units(row["version"], 1)
        prior = heads.get(key)
        _require(version == (prior["version"] + 1 if prior else 1), "VIEW_REVISION_CONFLICT")
        for field in ("available_at", "recorded_at"):
            when = _stamp(row[field])
            _require(when <= cutoff and (not prior or when >= _stamp(prior[field])), "VIEW_TIME")
        _require(not prior or prior["instrument_id"] == row["instrument_id"], "VIEW_IDENTITY")
        heads[key] = row
    return heads


def _registered_views(db, policy, cutoff, citations):
    """Read the complete visible history for the host-confirmed set, including withdrawn heads."""
    from domains.investment import views

    _require(db is not None, "VIEW_REGISTRY_REQUIRED")
    _require(db.execute("SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='inv_views_records'").fetchone()
             and not db.execute("SELECT 1 FROM temp.sqlite_schema WHERE name='inv_views_records' COLLATE NOCASE").fetchone(),
             "VIEW_REGISTRY_SCOPE")
    rules = policy["instructions"]
    _require(type(rules) is dict and rules, "MISSING_VIEW_METHOD")
    keys = sorted(_id(key) for key in rules)
    options = dict(cutoff=cutoff, mode="replay", citations=citations)
    # 01 supplies opinions only. D11 strategy shares are not score adjustments.
    packet = views.fusion_handoff(db, keys, **options)
    handoff = packet["handoff"]
    _require(handoff["schema"] == "investment-views-research/1" and handoff["consumer"] == "02"
             and handoff["cutoff"] == cutoff and handoff["mode"] == "replay"
             and handoff["target_status"] == "NO_TARGET" and handoff["method"] is None
             and packet["status"] == "method_unset" and packet["suggestion"] is None,
             "VIEW_HANDOFF_SCOPE")
    _require(not packet["conflicts"], "OPPOSING_VIEWS")
    _require(not packet["duplicate_facts"], "DUPLICATE_VIEW_FACT")
    history, active, excluded = [], [], []
    for key in keys:
        revisions = views.history(db, "view", key, **options)
        _require(revisions and all(row["record_id"] == key and row["kind"] == "view"
                                   for row in revisions), "INCOMPLETE_VIEW_SET")
        head = revisions[-1]
        if head["status"] == "active":
            active.append(head)
        else:
            _require(head["status"] in ("withdrawn", "expired"), "VIEW_NOT_VERIFIED")
            excluded.append(dict(view_id=key, reason=head["status"]))
        history.extend(revisions)
    _require(digest(active) == digest(handoff["views"]) and digest(excluded) == digest(packet["excluded"]),
             "VIEW_HANDOFF_CHANGED")
    return history, digest(packet)


def fuse_views(request, *, scores, policy, db=None, history=None, citations=None):
    """Review the registered opinions at decision time. A supplied copy can only corroborate them."""
    import sqlite3

    cutoff = _scope(request)
    received = digest([request, scores, policy, history])
    try:
        rows, packet_hash = _registered_views(db, policy, cutoff, citations)
        if history is not None:
            _require(digest(history) == digest(rows), "VIEW_HISTORY_MISMATCH")
        result = _apply_view_rules(request, scores=scores, history=rows, policy=policy)
        again, current = _registered_views(db, policy, cutoff, citations)
        _require(digest(again) == digest(rows) and current == packet_hash
                 and digest([request, scores, policy, history]) == received, "VIEW_REGISTRY_CHANGED")
    except (KeyError, TypeError, AttributeError, sqlite3.Error) as exc:
        raise ValueError("INCOMPLETE_VIEW_REGISTRY") from exc
    return dict(result, history_sha256=digest(rows), handoff_sha256=packet_hash,
                revisions={r["record_id"]: r["version"] for r in rows})


def _apply_view_rules(request, *, scores, history, policy):
    """Apply explicit hard exclusions and soft, directional score tilts.

    Pin [scores, history, policy]. Include the complete 01 view history
    through decision_at. Policy binds each revision to an instrument, kind and method. A
    withdrawal supersedes confirmation. An amendment needs fresh confirmation.
    """
    cutoff = _scope(request)
    config = _packet(policy, request, cutoff, "effective", "instructions strategy_id horizon")
    batch = _packet(scores, request, cutoff, "valid", "strategy_id horizon values fact_ids")
    _require(config == request["policy_ref"] and batch == request["snapshot_id"]
             and _id(scores["strategy_id"]) == policy["strategy_id"]
             and _id(scores["horizon"]) == policy["horizon"], "FUSION_BINDING")
    rules = policy["instructions"]
    heads = _view_heads(history, cutoff)
    _require(type(rules) is dict and rules.keys() == heads.keys(), "INCOMPLETE_VIEW_SET")
    _require(type(scores["values"]) is dict and scores["values"], "MISSING_SCORE")
    base = {_id(i): _number(v) for i, v in scores["values"].items()}
    adjusted = dict(base)
    _require(type(scores["fact_ids"]) is list, "SCORE_FACTS")
    facts = {_id(fact) for fact in scores["fact_ids"]}
    _require(len(facts) == len(scores["fact_ids"]), "DUPLICATE_FACT")
    excluded, directions, contributions, ignored = set(), {}, [], []
    for key, row in heads.items():
        rule = rules[key]
        _fields(rule, "version instrument_id kind method confirmed", optional="amount")
        instrument = _id(row["instrument_id"])
        _require(rule["instrument_id"] == instrument and row["horizon"] == policy["horizon"]
                 and instrument in base, "VIEW_SCOPE")
        if row.get("withdrawn") is True:
            _require(row["version"] > 1, "ORPHAN_WITHDRAWAL")
            _fields(row, "withdrawal_source withdrawal_reason")
            _fields(row["withdrawal_source"], "source version locator")
            for field in ("source", "version", "locator"):
                _id(row["withdrawal_source"][field])
            _id(row["withdrawal_reason"])
            ignored.append({"view_id": key, "version": row["version"], "reason": "withdrawn"})
            continue
        _fields(row, "expires_at direction evidence status")
        _require(row.get("withdrawn", False) is False and
                 _stamp(row["available_at"]) < _stamp(row["expires_at"]), "VIEW_TIME")
        if cutoff >= _stamp(row["expires_at"]):
            ignored.append({"view_id": key, "version": row["version"], "reason": "expired"})
            continue
        _require(row["status"] == "active" and rule["confirmed"] is True
                 and _units(rule["version"], 1) == row["version"], "UNCONFIRMED_REVISION")
        _require(type(row["evidence"]) is list and row["evidence"], "MISSING_VIEW_EVIDENCE")
        for proof in row["evidence"]:
            _fields(proof, "source version locator available_at read_at")
            _require(_stamp(proof["available_at"]) <= _stamp(proof["read_at"]) <= cutoff, "EVIDENCE_TIME")
            ref = tuple(_id(proof[k]) for k in ("source", "version", "locator"))
            _require(ref not in facts, "DUPLICATE_EVIDENCE")
            facts.add(ref)
            if "fact_id" in proof:
                fact = _id(proof["fact_id"])
                _require(fact not in facts, "DUPLICATE_FACT")
                facts.add(fact)
        direction = row["direction"]
        _require(direction in ("bullish", "bearish"), "DIRECTION_REQUIRED")
        _require(directions.setdefault(instrument, direction) == direction, "OPPOSING_VIEWS")
        kind = (rule["kind"], rule["method"])
        delta = Decimal(0)
        if kind == ("hard", "exclude"):
            _require(direction == "bearish" and "amount" not in rule, "INVALID_EXCLUSION")
            excluded.add(instrument)
        elif kind == ("soft", "tilt"):
            _fields(rule, "amount")
            amount = _number(rule["amount"])
            _require(amount > 0, "INVALID_TILT")
            delta = amount if direction == "bullish" else amount.copy_negate()
            with localcontext(Context(prec=50)):
                adjusted[instrument] += delta
        else:
            raise ValueError("HARD_SOFT_MISMATCH")
        contributions.append({"view_id": key, "version": row["version"], "instrument_id": instrument,
                              "method": rule["method"], "delta": format(delta, "f"),
                              "evidence": digest(row["evidence"])})
    return {**_result(request, scores, history, policy), "status": "ok", "before": dict(scores["values"]),
            "after": {i: format(v, "f") for i, v in adjusted.items() if i not in excluded},
            "excluded": sorted(excluded), "contributions": contributions, "ignored": ignored}


def _pair(values, ids, reason):
    _require(type(values) is dict and values.keys() == set(ids), reason)
    return tuple(_number(values[s]) for s in ids)


def optimize_strategies(request, *, estimates, policy, solution=None):
    """Maximize net mean minus half risk_aversion times variance.

    Two long-only strategies share 100% of the investable sleeve. Returns,
    linear costs and covariance use one horizon. Weights have 8 decimal places.
    Optionally audit a submitted solution instead of using the closed form.
    Risk contributions are components of variance, including covariance.
    Pin [estimates, policy, solution], including None for the internal solver.
    """
    cutoff = _scope(request)
    ref = _packet(estimates, request, cutoff, "valid", "returns covariance horizon risk_horizon "
                  "sample_size window_end limitations")
    config = _packet(policy, request, cutoff, "effective", "objective risk_aversion caps costs "
                     "cost_horizon min_samples")
    _require(config == request["policy_ref"] and ref == request["snapshot_id"], "STALE_BINDING")
    _require(policy["objective"] == "net_mean_variance", "UNSUPPORTED_OBJECTIVE")
    _require(_id(estimates["horizon"]) == estimates["risk_horizon"] == policy["cost_horizon"],
             "HORIZON_MISMATCH")
    _require(_stamp(estimates["window_end"]) <= _stamp(estimates["published_at"]), "FUTURE_ESTIMATE")
    _require(_units(estimates["sample_size"]) >= _units(policy["min_samples"], 2), "INSUFFICIENT_SAMPLE")
    _id(estimates["limitations"])
    caps = policy["caps"]
    _require(type(caps) is dict and len(caps) == 2, "TWO_STRATEGIES_REQUIRED")
    ids = sorted(_id(s) for s in caps)
    risk = _number(policy["risk_aversion"])
    mean = _pair(estimates["returns"], ids, "RETURN_KEYS")
    cost = _pair(policy["costs"], ids, "COST_KEYS")
    _require(risk > 0 and min(cost) >= 0, "INVALID_MODEL_PARAMETER")
    cap1, cap2 = _pair(caps, ids, "CAP_KEYS")
    matrix = estimates["covariance"]
    _require(type(matrix) is dict and matrix.keys() == caps.keys(), "INVALID_RISK_MATRIX")
    a, b = _pair(matrix[ids[0]], ids, "INVALID_RISK_MATRIX")
    c, d = _pair(matrix[ids[1]], ids, "INVALID_RISK_MATRIX")
    with localcontext(Context(prec=110)):
        _require(a >= 0 and d >= 0 and b == c and a*d >= b*b, "INVALID_RISK_MATRIX")
        step = Decimal("0.00000001")
        _require(0 <= cap1 <= 1 and 0 <= cap2 <= 1, "INVALID_CAP")
        lo = 1 - cap2.quantize(step, rounding="ROUND_DOWN")
        hi = cap1.quantize(step, rounding="ROUND_DOWN")
        _require(lo <= hi, "INFEASIBLE")
        if solution is None:
            slope = mean[0] - cost[0] - mean[1] + cost[1] + risk*(d - b)
            curvature = risk*(a + d - 2*b)
            best = slope / curvature if curvature else (hi if slope > 0 else lo)
            x = max(lo, min(best, hi)).quantize(step)
            y = 1 - x
        else:
            solver = _packet(solution, request, cutoff, "optimal", "policy_ref estimates_ref weights objective_value")
            _require(solver not in (ref, config) and solution["policy_ref"] == config
                     and solution["estimates_ref"] == ref, "SOLVER_BINDING")
            _require(max(_stamp(estimates["read_at"]), _stamp(policy["read_at"]))
                     <= _stamp(solution["published_at"]), "SOLVER_TIME")
            x, y = _pair(solution["weights"], ids, "SOLVER_KEYS")

        _require(0 <= x <= cap1 and 0 <= y <= cap2 and x + y == 1 and x == x.quantize(step),
                 "WEIGHT_CONSTRAINT")
        first, second = x*(a*x + b*y), y*(c*x + d*y)
        variance = first + second
        fees = x*cost[0] + y*cost[1]
        net = x*mean[0] + y*mean[1] - fees
        objective = net - risk*variance/2
        if solution is not None:
            claimed = solution["objective_value"]
            _require(type(claimed) is str and re.fullmatch(r"-?[0-9]{1,30}(?:\.[0-9]{1,50})?", claimed)
                     and Decimal(claimed) == objective, "OBJECTIVE_MISMATCH")

        # For a concave quadratic, neither feasible adjacent tick may improve it.
        for u in (x - step, x + step):
            if lo <= u <= hi:
                v = 1 - u
                alternative = u*(mean[0] - cost[0]) + v*(mean[1] - cost[1])
                alternative -= risk*(a*u*u + 2*b*u*v + d*v*v)/2
                _require(alternative <= objective, "NONOPTIMAL_SOLUTION")
        return {**_result(request, estimates, policy, solution), "status": "optimal",
                "solver": "closed_form" if solution is None else "verified_submission",
                "weights": dict(zip(ids, map(_decimal_text, (x, y)))), "objective_value": _decimal_text(objective),
                "variance": _decimal_text(variance),
                "risk_contributions": dict(zip(ids, map(_decimal_text, (first, second)))),
                "net_return": _decimal_text(net), "cost": _decimal_text(fees), "horizon": estimates["horizon"],
                "sample_size": estimates["sample_size"], "limitations": estimates["limitations"]}
