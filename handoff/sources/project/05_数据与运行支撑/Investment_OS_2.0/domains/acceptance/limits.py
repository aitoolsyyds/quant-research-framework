"""Reconcile original limits at decision time. This code cannot issue an authorization."""
from decimal import Decimal

from domains.control.contracts import _require, _time, digest
from domains.execution.admission import select_policy
from domains.investment import policy

# 01 and the Portal use percentage strings. 03 enforces integer basis points.
_PERCENT = {"max_position_pct": "max_position_bps", "max_gross_exposure_pct": "max_gross_bps",
            "max_drawdown_pct": "max_drawdown_bps"}


def _percent(points):
    units, digits = divmod(points, 100)
    return f"{units}.{digits:02d}"


def display_limits(limits):
    return dict(max_order_qty=str(limits["max_order_qty"]), max_positions=limits["max_positions"],
                limit_action=limits["limit_action"], drawdown_action=limits["drawdown_action"],
                **{key: _percent(limits[ref]) for key, ref in _PERCENT.items()})


def compare(record, applied, scope, *, partial=False):
    values = policy._limits({key: record.get(key) for key in policy.LIMITS})
    missing = []
    for key, value in values.items():
        if value is None:
            _require(partial, "MISSING_LIMIT:" + scope + ":" + key)
            missing.append("MISSING_" + key.upper())
            continue
        if key in _PERCENT:
            matches = Decimal(value) == Decimal(_percent(applied[_PERCENT[key]]))
        elif key == "max_order_qty":
            matches = Decimal(value) == applied[key]
        else:
            matches = value == applied[key]
        _require(matches, "LIMIT_CONFLICT:" + scope + ":" + key)
    return missing


def selected(risk, config, decision_at, events):
    """Re-resolve 03 pins, including strategies with no external orders after netting."""
    book = risk["account"]
    if config.get("expires_at") is not None:
        expiry = _time(config["expires_at"])
        orders = {o["order_id"] for o in risk["orders"]}
        _require(_time(risk["as_of"]) < expiry and all(
            _time(e["occurred_at"]) < expiry for e in events
            if e["kind"] in ("reserve", "fill") and e["payload"]["order_id"] in orders),
            "LIMIT_CONFIG_EXPIRED")
    common, strategies = None, {}
    for sid in sorted(book["strategy_ids"]):
        row = select_policy(risk["policies"], account=book, strategy_id=sid, as_of=risk["as_of"],
                            trusted=risk["trusted"])
        _require(row["config_id"] == config["config_id"]
                 and max(_time(row["available_at"]), _time(row["effective_at"])) <= _time(decision_at)
                 <= _time(risk["as_of"]), "LIMIT_POLICY_SCOPE")
        if common is None:
            common = row["account_limits"]
        _require(common == row["account_limits"] and sid not in strategies, "ACCOUNT_LIMIT_DISAGREEMENT")
        strategies[sid] = row
    _require(strategies, "MISSING_STRATEGY_POLICY")
    missing = compare(config, common, "portal", partial=True)
    return common, strategies, missing


def verify_display(view, common, strategies, missing):
    """Never treat an absent field as zero. Check recorded values independently of formatting."""
    rows = view["pages"].get("risk", [])
    combined = "account_sources_sha256" in view or view.get("source_ref") == "combined-account/1"
    if combined:
        declared = view.get("gaps", {}).get("personal", [])
        _require(set(missing) <= set(declared), "HIDDEN_LIMIT_GAP")
    seen = set()
    for row in rows:
        sid = row.get("origin_strategy_id")
        _require(sid is None or (isinstance(sid, str) and sid in strategies), "UNKNOWN_RISK_STRATEGY")
        applied = common if sid is None else strategies[sid]["strategy_limits"]
        compare(row, applied, "risk", partial=not combined)
        if combined:
            _require(sid not in seen and row["record_id"] == ("risk" if sid is None else "risk-" + sid),
                     "DUPLICATE_LIMIT_ROW")
            _require(row.get("policy_sha256") == digest(common if sid is None else strategies[sid]),
                     "DISPLAY_POLICY_CONFLICT")
            seen.add(sid)
    if combined:
        _require(seen == set(strategies) | {None}, "LIMIT_ROW_COVERAGE")


def verify_research(db, sources, risk, now):
    """Bind the 01 policy actually adopted on every research route to both 03 limit sets."""
    for sid, source in sources.items():
        inputs = source["proposal"]["inputs"]
        plan = inputs["plan"]
        if plan["route"] == "quant":
            continue
        approved = policy.policy_at(db, plan["portfolio_id"], as_of=plan["as_of"], read_at=now)["configuration"]
        _require(approved and approved["strategy_id"] == sid
                 and all(approved[k] == plan[k] for k in ("account_id", "currency", "mode"))
                 and all(c["policy_version"] == approved["sha256"] for c in inputs["research"]["cards"]),
                 "RESEARCH_LIMIT_SCOPE")
        actual = select_policy(risk["policies"], account=risk["account"], strategy_id=sid,
                               as_of=risk["as_of"], trusted=risk["trusted"])
        for level in ("account_limits", "strategy_limits"):
            compare(approved[level], actual[level], sid + "." + level)
