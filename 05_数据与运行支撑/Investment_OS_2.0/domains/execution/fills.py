"""03 X05–07. Opening price/size check, confirmed quantities and per-fill costs.

No scheduler, broker, ledger or automatic cancellation. The host authenticates
and pins current sources, resolves revisions and provides account-wide unique
event and fill IDs. A preview is never evidence of a fill. Times include offsets,
validity ends are exclusive. USD money is integer cents throughout.
"""
from datetime import timedelta

from domains.control.contracts import _hash, _require, _text, _time, digest
from .orders import _check, _direction, _units, order_state, risk_order


def _risk_binding(intent, order, receipt, opening, cutoff):
    """Use the exact R08 recheck projection for this order, not a boolean flag."""
    _check(receipt, "decision reason as_of decision_sha256 valid_until bindings execution_eligible")
    _require(receipt["decision"] == "allow" and receipt["reason"] == "IDENTICAL_RISK_INPUTS"
             and receipt["execution_eligible"] is False, "RISK_RECHECK_REQUIRED")
    _hash(receipt["decision_sha256"])
    earliest = max(_time(intent["as_of"]), _time(order["earliest_execution_at"]))
    _require(earliest <= _time(receipt["as_of"]) <= opening <= cutoff
             < _time(receipt["valid_until"]), "STALE_RISK")
    rows = receipt["bindings"]
    _require(type(rows) is list and rows, "RISK_BINDINGS_REQUIRED")
    seen = set()
    for row in rows:
        _require(type(row) is dict, "INVALID_RISK_BINDING")
        key = _text(row.get("order_id"))
        _require(key not in seen, "DUPLICATE_ORDER_BINDING")
        seen.add(key)
        if key != order["order_id"]:
            continue
        for field in ("target_id", "config_id", "strategy_id", "instrument_id",
                      "judgment_id", "judgment_version", "report_ref"):
            _require(field in row and digest(row[field]) == digest(order[field]), "RISK_SCOPE_MISMATCH")
        for field in ("route", "judgment_ref", "score_ref"):
            _require(field in row and row[field] == intent[field], "EVIDENCE_REVISED")
        for field in ("report_sha256", "policy_sha256"):
            _hash(row.get(field))
        _require(row.get("order_sha256") == digest(order), "ORDER_REVISED")
    _require(order["order_id"] in seen, "ORDER_NOT_RECHECKED")


def _capacity(intent, risk, quote, session, model, trusted, as_of):
    order = risk_order(intent)
    _require(order["mode"] == "paper_simulation", "PAPER_ONLY")
    _check(trusted, "intent risk quote session model")
    for key, value in (("intent", intent), ("risk", risk), ("session", session),
                       ("model", model), ("quote", quote)):
        _require(value is not None, "MISSING_" + key.upper())
        _require(trusted[key] == digest(value), key.upper() + "_UNVERIFIED_OR_REVISED")
    _check(session, "session_id market open close status available_at source_ref")
    _text(session["source_ref"])
    _text(session["session_id"])
    opening, cutoff = _time(session["open"]), _time(as_of)
    _require(session["market"] == "XNAS" and session["status"] == "open"
             and _time(session["available_at"]) <= opening <= cutoff < _time(session["close"]),
             "INVALID_SESSION")
    _require(_time(order["earliest_execution_at"]) <= opening <= cutoff
             < _time(order["valid_until"]), "OUTSIDE_ORDER_WINDOW")
    _risk_binding(intent, order, risk, opening, cutoff)
    _check(model, "model_id version source_ref policy_id method effective_at valid_until available_at "
                  "participation_bps max_quote_age_seconds")
    _text(model["source_ref"])
    _text(model["model_id"])
    _units(model["version"], 1)
    _require(model["method"] == "raw_open" and model["policy_id"] == intent["policy_id"]
             and max(_time(model["effective_at"]), _time(model["available_at"])) <= opening <= cutoff
             < _time(model["valid_until"]), "INVALID_OPEN_MODEL")
    rate = _units(model["participation_bps"])
    age = _units(model["max_quote_age_seconds"], 1)
    _require(rate <= 10000 and age <= 86400, "INVALID_CAPACITY_POLICY")
    _check(quote, "instrument_id session_id currency price_basis purpose source_ref version observed_at "
                  "available_at received_at valid_until halted price_cents volume_qty executable_qty")
    _text(quote["source_ref"])
    _units(quote["version"], 1)
    _require(quote["instrument_id"] == intent["instrument_id"] and quote["session_id"] == session["session_id"]
             and quote["currency"] == "USD" and quote["price_basis"] == "raw"
             and quote["purpose"] == "execution_open", "NON_EXECUTABLE_QUOTE")
    _require(quote["halted"] is False, "HALTED_OR_UNKNOWN")
    _require(_time(quote["observed_at"]) == opening <= _time(quote["available_at"])
             <= _time(quote["received_at"]) <= cutoff < _time(quote["valid_until"])
             and cutoff - opening < timedelta(seconds=age), "STALE_OR_FUTURE_QUOTE")
    _require(quote["price_cents"] is not None, "MISSING_OPEN_PRICE")
    _require(quote["volume_qty"] is not None, "MISSING_VOLUME")
    _require(quote["executable_qty"] is not None, "MISSING_EXECUTABLE_QUANTITY")
    price = _units(quote["price_cents"], 1)
    volume = _units(quote["volume_qty"])
    capacity = min(_units(quote["executable_qty"]), volume * rate // 10000)
    within = price <= order["limit_price_cents"] if order["side"] == "BUY" else price >= order["limit_price_cents"]
    if not within:
        return 0, "PRICE_LIMIT"
    if volume == 0:
        return 0, "ZERO_VOLUME"
    return min(capacity, order["qty"]), "CAPACITY" if capacity < order["qty"] else "WITHIN_LIMIT"


def match_open(intent, *, risk, quote, session, model, trusted, as_of):
    """X05. Evaluate one opening slice for a fresh intent. Never post events.

    risk is the R08 recheck readback. trusted contains independently pinned
    digest(record) for intent, risk, quote, session and model. executable_qty
    is the remaining executable allocation for this order at this opening.
    Missing evidence gives qty=None. A valid non-crossing quote gives qty=0.
    """
    base = dict(as_of=as_of, execution_eligible=False, confirmed=False)
    try:
        qty, reason = _capacity(intent, risk, quote, session, model, trusted, as_of)
    except ValueError as exc:
        return dict(base, status="rejected", qty=None, price_cents=None, reason=str(exc))
    status = "unfilled" if not qty else "filled" if qty == intent["qty"] else "partial"
    return dict(base, status=status, reason=reason, intent_id=intent["intent_id"],
                input_sha256=digest(trusted), session_id=session["session_id"], model_id=model["model_id"],
                source_ref=quote["source_ref"], qty=qty, price_cents=quote["price_cents"] if qty else None,
                remaining_qty=intent["qty"] - qty, currency=intent["currency"])


def reconcile_fills(intent, events, *, as_of):
    """X06. Fold confirmed, raw fills once using X04's single transition table.

    Results are cumulative readbacks, never incremental postings. A rejected
    suffix is quarantined. Retain unconfirmed remainder, including fee reserve,
    during cancellation and timeout. cash_change_cents uses reported charges.
    Pass each cost_inputs entry to fill_cost for independent fee verification.
    """
    state = order_state(intent, events, as_of=as_of)
    notional = sum(row["qty"] * row["price_cents"] for row in state["fills"])
    remaining = state["remaining_qty"]
    fee_reserve = intent["fee_cents"] - state["fee_cents"] if remaining else 0
    buy = intent["side"] == "BUY"
    scope = {k: intent[k] for k in ("account_id", "instrument_id", "config_id", "mode", "currency", "side")}
    fields = "fill_id qty price_cents fee_cents fee_ref price_basis available_at source_ref".split()
    costs = [dict(scope, occurred_at=row["at"], **{k: row[k] for k in fields}) for row in state["fills"]]
    return dict(state, account_id=intent["account_id"], instrument_id=intent["instrument_id"],
                cost_inputs=costs, fees_verified=False,
                position_id=intent["position_id"], side=intent["side"], currency=intent["currency"],
                notional_cents=notional, cash_change_cents=(-notional if buy else notional) - state["fee_cents"],
                held_cash_cents=remaining * intent["limit_price_cents"] + fee_reserve if buy else 0,
                held_qty=0 if buy else remaining, remaining_fee_cents=fee_reserve,
                input_sha256=digest([intent, events, as_of]))


def _charge(notional, rate):
    _require(_units(rate) <= 10000, "INVALID_RATE_BPS")
    return (notional * rate + 5000) // 10000


def fill_cost(fill, *, policy, reference, as_of):
    """X07. Audit one fill or a zero-quantity observation under an explicit policy.

    Rates are basis points, minimum per fill, commission and side-specific tax
    each rounded half up to cents. embedded_spread_cents is the *total* price-
    embedded cost for these shares. Signed adverse deviation includes that
    spread. Only the verified explicit fee changes cash beyond the trade value.
    Missing evidence or a fee discrepancy raises ValueError before any net result.
    """
    _check(fill, "account_id instrument_id config_id mode currency side fill_id qty price_cents "
                 "fee_cents fee_ref price_basis occurred_at available_at source_ref")
    _check(policy, "account_id config_id mode currency fee_ref source_ref version effective_at "
                   "valid_until available_at rounding minimum_fee_cents commission_bps buy_tax_bps sell_tax_bps")
    _check(reference, "instrument_id currency price_basis price_cents embedded_spread_cents "
                      "observed_at available_at source_ref")
    for row in (fill, policy, reference):
        _text(row["source_ref"])
        _require(row["currency"] == "USD", "USD_REQUIRED")
    for key in ("account_id", "config_id", "mode", "fee_ref"):
        _require(_text(fill[key]) == policy[key], "FEE_SCOPE_MISMATCH")
    _require(fill["mode"] == "paper_simulation" and fill["price_basis"] == reference["price_basis"] == "raw"
             and _text(fill["instrument_id"]) == reference["instrument_id"], "COST_SCOPE")
    _units(policy["version"], 1)
    _require(policy["rounding"] == "half_up_per_fill", "UNSUPPORTED_FEE_POLICY")
    occurred = _time(fill["occurred_at"])
    _require(occurred <= _time(fill["available_at"]) <= _time(as_of), "FILL_TIME")
    _require(max(_time(policy["effective_at"]), _time(policy["available_at"])) <= occurred
             < _time(policy["valid_until"]), "FEE_POLICY_TIME")
    _require(_time(reference["observed_at"]) <= _time(reference["available_at"]) <= occurred,
             "REFERENCE_TIME")
    sign = _direction(fill["side"])
    qty = _units(fill["qty"])
    if qty:
        _text(fill["fill_id"])
        price = _units(fill["price_cents"], 1)
    else:
        _require(fill["fill_id"] is None and fill["price_cents"] is None, "NO_FILL_EXPECTED")
        price = 0
    notional = price * qty
    minimum = _units(policy["minimum_fee_cents"])
    commission = _charge(notional, policy["commission_bps"])
    commission = max(commission, minimum) if qty else 0
    buy_tax = _charge(notional, policy["buy_tax_bps"])
    sell_tax = _charge(notional, policy["sell_tax_bps"])
    tax = buy_tax if sign > 0 else sell_tax
    fee = commission + tax
    _require(_units(fill["fee_cents"]) == fee, "FEE_DISCREPANCY")
    deviation = sign * (price - _units(reference["price_cents"], 1)) * qty
    spread = _units(reference["embedded_spread_cents"])
    _require(qty or not spread, "NO_FILL_SPREAD")
    return dict(fill_id=fill["fill_id"], instrument_id=fill["instrument_id"], side=fill["side"],
                qty=qty, price_cents=fill["price_cents"], currency="USD", notional_cents=notional,
                fee_ref=policy["fee_ref"], fee_version=policy["version"], commission_cents=commission,
                tax_cents=tax, fee_cents=fee, cash_change_cents=-sign * notional - fee,
                reference_price_cents=reference["price_cents"], deviation_cents=deviation,
                embedded_spread_cents=spread, slippage_cents=deviation - spread,
                input_sha256=digest([fill, policy, reference]), occurred_at=fill["occurred_at"], as_of=as_of)
