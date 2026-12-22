"""R01–03. Validate decoded JSON without reading a store or granting authority.

The host authenticates sources and supplies *independent, current* SHA-256
pins in trusted: account, policies[strategy_id], reports[report_ref].
A policy pin attests human confirmation. A report pin attests the exact
order, route and permitted evidence as of decision. active_refs maps
current evidence digests to exclusive expiries, as in orders. Never derive
pins or current evidence from request fields.
position_id identifies a reconciled book revision. Versions are positive
integers. Clocks are offset ISO instants, exclusive at expiry. Invalid
evidence raises ValueError. All modes, including actual_planning, are inert.
"""
from copy import deepcopy

from domains.control.contracts import _hash, _require, _text, _time, digest
from domains.investment.policy import MODES


_SCOPE = ("account_id", "mode", "currency")
_ACTIONS = ("block_new", "pause_and_review")
_ORDER = ("run_id order_id target_id account_id mode currency position_id account_version "
          "strategy_id strategy_version config_id instrument_id judgment_id judgment_version "
          "report_ref side order_type qty price_cents limit_price_cents fee_cents "
          "decision_at earliest_execution_at valid_until")
_LIMITS = ("max_order_qty max_positions max_position_bps max_sector_bps max_asset_bps "
           "max_gross_bps max_drawdown_bps limit_action drawdown_action")
_MARKET = ("max_quote_age_seconds window_seconds participation_bps max_spread_bps max_deviation_bps")


def _fields(row, names, *, exact=False):
    _require(type(row) is dict, "RECORD_REQUIRED")
    required = set(names.split())
    missing = sorted(required - row.keys())
    _require(not missing, "MISSING: " + ", ".join(missing))
    _require(not exact or row.keys() == required, "UNEXPECTED_FIELDS")


def _units(value, minimum=0):
    _require(type(value) is int and minimum <= value < 10**18, "INVALID_INTEGER_UNITS")
    return value


def _scope(row):
    _fields(row, "account_id mode currency")
    _require(row["mode"] in MODES and row["currency"] == "USD", "ACCOUNT_MODE_OR_CURRENCY")
    return tuple(_text(row[k]) for k in _SCOPE)


def _pin(trusted, kind, row, key=None):
    _require(type(trusted) is dict, "MISSING_TRUSTED_SOURCES")
    expected = trusted.get(kind)
    if key is not None:
        _require(type(expected) is dict, "MISSING_" + kind.upper())
        expected = expected.get(key)
    checksum = digest(row)
    _require(checksum == expected, kind.upper() + "_UNVERIFIED_OR_REVISED")
    return checksum


def _account(account, trusted, at):
    _scope(account)
    _fields(account, "position_id version source_ref status as_of available_at valid_until")
    _text(account["position_id"])
    _text(account["source_ref"])
    _units(account["version"], 1)
    _require(account["status"] == "reconciled", "UNRECONCILED_ACCOUNT")
    _require(_time(account["as_of"]) <= _time(account["available_at"]) <= at < _time(account["valid_until"]),
             "STALE_ACCOUNT")
    return _pin(trusted, "account", account)


def _limits(row):
    _fields(row, _LIMITS, exact=True)
    for name, value in row.items():
        if name.endswith("_action"):
            _require(value in _ACTIONS, "UNKNOWN_ACTION: " + name)
        else:
            _units(value)
            if name.endswith("_bps"):
                _require(value <= 10000, "INVALID_LIMIT: " + name)


def select_policy(policies, *, account, strategy_id, as_of, trusted):
    """R01. Select the last visible effective/withdrawal event, never fall
    back after withdrawal or expiry. config_id is immutable. A replacement
    must name its predecessor in supersedes. No implicit limits or actions.
    """
    at = _time(as_of)
    scope = _scope(account)
    _text(strategy_id)
    _require(type(policies) is list, "POLICIES_REQUIRED")
    candidates = {}
    ids = set()
    for row in policies:
        _fields(row, "status")
        if row["status"] == "draft":
            continue
        _fields(row, "strategy_id account_id mode")
        if (row["account_id"], row["mode"], row["strategy_id"]) != (*scope[:2], strategy_id):
            continue
        _require(_scope(row) == scope, "POLICY_SCOPE")
        _require(row["status"] in ("effective", "withdrawn"), "UNKNOWN_POLICY_STATE")
        _fields(row, "config_id available_at effective_at version supersedes")
        start = _time(row["effective_at"])
        if max(start, _time(row["available_at"])) > at:
            continue
        key = _text(row["config_id"])
        _units(row["version"], 1)
        if start in candidates:
            raise ValueError(f"POLICY_CONFLICT: {candidates[start]['config_id']}, {key}")
        _require(key not in ids, "DUPLICATE_CONFIG: " + key)
        candidates[start] = row
        ids.add(key)
    _require(candidates, "MISSING_EFFECTIVE_POLICY: " + strategy_id)
    latest = None
    for start in sorted(candidates):
        row = candidates[start]
        if latest is None:
            _require(row["supersedes"] is None, "MISSING_POLICY_PREDECESSOR")
        else:
            _require(row["supersedes"] == latest["config_id"] and row["version"] > latest["version"],
                     f"POLICY_CONFLICT: {latest['config_id']}, {row['config_id']}")
        latest = row
    _require(latest["status"] == "effective", "POLICY_WITHDRAWN: " + latest["config_id"])
    _fields(latest, "expires_at confirmation_ref confirmed_at source_ref strategy_version "
                    "account_limits strategy_limits " + _MARKET)
    _text(latest["confirmation_ref"])
    _text(latest["source_ref"])
    _units(latest["strategy_version"], 1)
    _require(_time(latest["confirmed_at"]) <= min(_time(latest["available_at"]), start), "LATE_CONFIRMATION")
    _require(at < _time(latest["expires_at"]), "POLICY_EXPIRED: " + latest["config_id"])
    _limits(latest["account_limits"])
    _limits(latest["strategy_limits"])
    for name in _MARKET.split():
        _units(latest[name], 1 if name.endswith("_seconds") else 0)
        if name.endswith("_bps"):
            _require(latest[name] <= 10000, "OUT_OF_RANGE: " + name)
    _require(latest["max_quote_age_seconds"] <= 86400, "INVALID_QUOTE_AGE")
    _pin(trusted, "policies", latest, strategy_id)
    return deepcopy(latest)


def normalize_order(order, *, account):
    """R02. Validate the final protective LIMIT order and its independent
    account scope. price_cents is the reference and limit_price_cents
    is the protective buy ceiling or sell floor. fee_cents
    is the total fee reserve, qty is positive whole shares. No coercion.
    """
    _fields(order, _ORDER, exact=True)
    _require(_scope(order) == _scope(account), "ACCOUNT_SCOPE_MISMATCH")
    _fields(account, "position_id version")
    _require((order["judgment_id"] is None) == (order["judgment_version"] is None), "UNBOUND_JUDGMENT")
    for name, value in order.items():
        if name in ("judgment_id", "judgment_version") and value is None:
            continue
        if name.endswith("_id") or name == "report_ref":
            _text(value)
        elif name.endswith("_version") or name in ("qty", "price_cents", "limit_price_cents"):
            _units(value, 1)
    _units(order["fee_cents"])
    _require(order["position_id"] == account["position_id"]
             and order["account_version"] == _units(account["version"], 1), "ACCOUNT_REVISION")
    _require(order["side"] in ("BUY", "SELL") and order["order_type"] == "LIMIT", "UNSUPPORTED_ORDER")
    _require(order["price_cents"] <= order["limit_price_cents"] if order["side"] == "BUY"
             else order["price_cents"] >= order["limit_price_cents"], "INVALID_PRICE_CONDITION")
    _require(_time(order["decision_at"]) < _time(order["earliest_execution_at"]) < _time(order["valid_until"]),
             "ORDER_WINDOW")
    return dict(order)


def _evidence(report, order, trusted, at):
    """R02 only carries the judgment pair. Recover route and digests from
    the authenticated per-order report. Null is distinct from missing.
    """
    _fields(report, "route judgment_ref score_ref")
    route = report["route"]
    _require(route in ("research", "quant", "joint", "manual"), "UNKNOWN_ROUTE")
    _require(route != "manual" or order["mode"] == "paper_simulation", "INVALID_MANUAL_MODE")
    _require((report["judgment_ref"] is None) == (order["judgment_id"] is None), "UNBOUND_JUDGMENT")
    if order["side"] == "BUY":
        if route in ("research", "joint"):
            _require(report["judgment_ref"] is not None, "MISSING_JUDGMENT")
        if route in ("quant", "joint"):
            _require(report["score_ref"] is not None, "MISSING_SCORE")
    refs = [report[k] for k in ("judgment_ref", "score_ref") if report[k] is not None]
    expires = [report["valid_until"]]
    for ref in refs:
        _hash(ref)
        current = trusted.get("active_refs")
        _require(type(current) is dict and ref in current and at < _time(current[ref]), "WITHDRAWN_OR_EXPIRED")
        expires.append(current[ref])
    _require(len(set(refs)) == len(refs), "DUPLICATE_EVIDENCE")
    return min(expires, key=_time)


def admit_order(order, *, account, policies, reports, trusted, as_of):
    """R03. reports[report_ref] is the verified 01/02 projection for the
    exact target leg. Check research scope, visibility at decision, latest
    judgment revision and permitted price/size. No self-asserted approval.
    """
    at = _time(as_of)
    snapshot = _account(account, trusted, at)
    order = normalize_order(order, account=account)
    policy = select_policy(policies, account=account, strategy_id=order["strategy_id"], as_of=as_of, trusted=trusted)
    _require(order["config_id"] == policy["config_id"]
             and order["strategy_version"] == policy["strategy_version"], "POLICY_MISMATCH")
    decision = _time(order["decision_at"])
    _require(decision <= _time(account["as_of"]), "ACCOUNT_PREDATES_DECISION")
    _require(max(_time(policy["effective_at"]), _time(policy["available_at"])) <= decision, "LATE_POLICY")
    _require(_time(order["earliest_execution_at"]) <= at < _time(order["valid_until"]), "ORDER_NOT_CURRENT")
    _require(type(reports) is dict and order["report_ref"] in reports, "MISSING_REPORT")
    report = reports[order["report_ref"]]
    keys = ("run_id order_id target_id account_id mode currency strategy_id strategy_version config_id position_id "
            "instrument_id judgment_id judgment_version side")
    _fields(report, keys + " source_ref purpose status published_at available_at received_at valid_until "
                           "price_cents max_qty")
    _require(report["source_ref"] == order["report_ref"] and all(report[k] == order[k] for k in keys.split()),
             "REPORT_SCOPE_OR_VERSION")
    _units(report["strategy_version"], 1)
    if report["judgment_version"] is not None:
        _units(report["judgment_version"], 1)
    _require(report["purpose"] == "pretrade" and report["status"] == "active", "REPORT_NOT_PERMITTED")
    _require(_time(report["published_at"]) <= _time(report["available_at"]) <= _time(report["received_at"])
             <= decision <= at < _time(report["valid_until"]), "REPORT_NOT_CURRENT")
    cap = _units(report["price_cents"], 1)
    _require(order["limit_price_cents"] <= cap if order["side"] == "BUY" else order["limit_price_cents"] >= cap,
             "JUDGMENT_PRICE_CONDITION")
    _require(order["qty"] <= _units(report["max_qty"], 1), "TARGET_QUANTITY")
    proof = _pin(trusted, "reports", report, order["report_ref"])
    expiry = _evidence(report, order, trusted, at)
    return dict(order=order, order_sha256=digest(order), policy=policy, policy_sha256=digest(policy),
                account_sha256=snapshot, report_sha256=proof, report_valid_until=expiry,
                route=report["route"], judgment_ref=report["judgment_ref"], score_ref=report["score_ref"],
                as_of=as_of, status="admitted_for_checks", execution_eligible=False)
