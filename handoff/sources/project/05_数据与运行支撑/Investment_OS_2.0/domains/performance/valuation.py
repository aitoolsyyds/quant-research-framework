"""S07-01..05. Read-only valuations of a single reconciled 03 account.

Pass the full outputs of ledger.reconcile, not a filtered ledger_view. The
host pins digest(manifest) independently. It authenticates the sources,
permanent IDs and policy, including explicit zero off-book balances. Cuts
bind audit['digest'], as_of, event_upper_seq, period_end, receivable_cents,
payable_cents. The last two are additional accruals OUTSIDE 03 cash.
Include an intermediate cut immediately after each intra-period flow.
Only account deposits and withdrawals count as external. Use separate
reconciled accounts for strategy-only NAVs, never apportion pooled cash.

Cents and quantities are integers. Ratios are fixed-point decimal strings.
Incomplete data suppress dependent values. Invalid, revised or conflicting
evidence raises ValueError. Corrected history needs a fresh pinned window.
"""
from copy import deepcopy
from decimal import Context, Decimal, localcontext
from fractions import Fraction

from domains.control.contracts import VERSION, _hash, _require, _text, _time, digest
from domains.execution.admission import _fields, _pin, _scope, _units
from domains.execution.ledger import replay


_SCOPE = "schema_version run_id account_id mode config_id position_id currency"
_BASIS = "scope valuation_basis cost_policy benchmark_ref eligibility_ref"
_FEES = ("commission", "tax", "financing", "other")


def _decimal(ratio):
    with localcontext(Context(prec=34)):
        return format(Decimal(ratio.numerator) / Decimal(ratio.denominator), "f")


def _check_manifest(manifest, trusted, as_of):
    _pin(trusted, "manifest", manifest)
    required = (_SCOPE + " ledger_id as_of event_upper_seq source_ref source_version available_at "
                "cuts price_basis scope valuation_basis cost_policy fee_types fees_complete slippage_in_price")
    _fields(manifest, required)
    optional = {"fill_cost_inputs", "fee_ref", "benchmark_ref", "eligibility_ref"}
    _require(manifest.keys() <= set(required.split()) | optional, "UNEXPECTED_FIELDS")
    _require(type(manifest.get("fill_cost_inputs", {})) is dict, "FEE_INPUTS")
    _scope(manifest)
    scope = {k: _text(manifest[k]) for k in _SCOPE.split()}
    _require(scope["schema_version"] == VERSION and manifest["ledger_id"] == digest(scope),
             "LEDGER_SCOPE_CONFLICT")
    _require(_time(manifest["as_of"]) <= _time(manifest["available_at"]) <= _time(as_of),
             "MANIFEST_TIME")
    for name in ("source_ref", "source_version", "scope", "valuation_basis", "cost_policy"):
        _text(manifest[name])
    _units(manifest["event_upper_seq"])
    _require(manifest["price_basis"] == "raw", "RAW_ONLY_DOUBLE_ACTION_RISK")
    _require(manifest["slippage_in_price"] is True, "SLIPPAGE_MUST_STAY_IN_PRICE")
    _require(type(manifest["fees_complete"]) is bool and type(manifest["fee_types"]) is dict,
             "FEE_EVIDENCE_REQUIRED")
    _require(type(manifest["cuts"]) is list and manifest["cuts"], "MISSING_CUTS")
    return scope


def _marks(audit, book, checked):
    marks = audit.get("marks")
    _require(type(marks) is list, "MISSING_MARKS")
    prices = {}
    for mark in marks:
        _fields(mark, _SCOPE + " instrument_id as_of price_basis price_cents source_ref "
                "source_version published_at available_at read_at", exact=True)
        instrument = _text(mark["instrument_id"])
        _require(instrument in book["positions"] and instrument not in prices, "MARK_COVERAGE_CONFLICT")
        _require(all(mark[k] == book[k] for k in _SCOPE.split()), "MARK_SCOPE_CONFLICT")
        _require(_time(mark["as_of"]) == _time(book["as_of"]) <= _time(mark["published_at"])
                 <= _time(mark["available_at"]) <= _time(mark["read_at"]) <= checked, "MARK_TIME")
        _require(mark["price_basis"] == "raw", "RAW_ONLY_DOUBLE_ACTION_RISK")
        _text(mark["source_ref"])
        _text(mark["source_version"])
        prices[instrument] = _units(mark["price_cents"], 1)
    _require(digest(marks) == audit["evidence"]["marks_digest"], "REVISED_MARKS")
    return prices


def _checks(audit, book):
    """Reject contradictory or truncated statement detail, even with a fresh outer pin."""
    expected = {k: book[k] for k in ("cash_cents", "fees_cents", "frozen_cents", "unsettled_cents")}
    expected["nav_cents"] = audit["nav_cents"]
    expected.update({"positions." + k: v["qty"] for k, v in book["positions"].items()})
    orders = {k: v["remaining_qty"] for k, v in book["orders"].items() if v["remaining_qty"]}
    _require(digest(orders) == digest(audit["open_orders"]), "OPEN_ORDER_CONFLICT")
    expected.update({"open_orders." + k: v for k, v in orders.items()})
    for fid, fill in book["fills"].items():
        for key in ("order_id", "instrument_id", "side", "qty", "price_cents", "fee_cents"):
            expected[f"fills.{fid}.{key}"] = fill[key]
    for row in audit["checks"]:
        _fields(row, "field actual expected source_ref match")
        name = _text(row["field"])
        _require(name in expected, "DUPLICATE_OR_UNKNOWN_STATEMENT_FIELD")
        value = expected.pop(name)
        _require(row["source_ref"] == audit["authority_ref"] and row["match"] is True
                 and type(row["actual"]) is type(row["expected"]) is type(value)
                 and row["actual"] == row["expected"] == value and row.get("delta", 0) == 0,
                 "STATEMENT_CONFLICT")
    _require(not expected, "INCOMPLETE_STATEMENT")


def _value_cut(opening, events, audit, cut, available_at):
    _fields(audit, "status snapshot checked_at authority_as_of authority_ref evidence "
            "differences checks nav_cents digest marks open_orders", exact=True)
    _require(audit["status"] == "reconciled" and audit["differences"] == []
             and type(audit["checks"]) is list and audit["checks"], "UNRECONCILED_LEDGER")
    _require(audit["digest"] == cut["audit_digest"] ==
             digest({k: v for k, v in audit.items() if k != "digest"}), "AUDIT_REVISION_CONFLICT")
    when, checked = _time(cut["as_of"]), _time(audit["checked_at"])
    _fields(audit["snapshot"], "as_of")
    snapshot_at = audit["snapshot"]["as_of"]
    _require(when == _time(snapshot_at) == _time(audit["authority_as_of"]) <= checked <=
             available_at, "CUTOFF_CONFLICT")
    _text(audit["authority_ref"])
    _fields(audit["evidence"], "marks_digest history_digest authority_digest", exact=True)
    _hash(audit["evidence"]["authority_digest"])
    seq = cut["event_upper_seq"]
    # Replay is the pure 03 verifier. No journal, orders, storage or service.
    book = replay(opening, events[:seq], as_of=snapshot_at, event_upper_seq=seq)
    _require(book["status"] != "pending" and digest(book) == digest(audit["snapshot"])
             and book["history_digest"] == audit["evidence"]["history_digest"], "SNAPSHOT_CONFLICT")
    _checks(audit, book)
    prices = _marks(audit, book, checked)
    missing = sorted(book["positions"].keys() - prices.keys())
    value = sum(book["positions"][i]["qty"] * price for i, price in prices.items())
    # 03 has already credited unsettled sales and dividends into cash.
    cash = book["cash_cents"]
    _require(cash == book["settled_cents"] + book["unsettled_cents"], "CASH_DIFFERENCE")
    receivable = _units(cut["receivable_cents"])
    payable = _units(cut["payable_cents"])
    base = None if missing else cash + value
    reported = _units(audit["nav_cents"])
    if not missing:
        _require(base == reported, "NAV_DIFFERENCE")
    nav = None if missing else base + receivable - payable
    point = dict(cut, snapshot_as_of=snapshot_at, checked_at=audit["checked_at"], snapshot_digest=book["digest"],
                 history_digest=book["history_digest"], authority_ref=audit["authority_ref"],
                 source_ref=book["source_ref"], marks=deepcopy(audit["marks"]),
                 positions=book["positions"], missing_prices=missing, cash_cents=cash,
                 unsettled_cents=book["unsettled_cents"], fees_cents=book["fees_cents"],
                 market_value_cents=None if missing else value, ledger_nav_cents=reported,
                 nav_cents=nav, difference_cents=None if missing else nav - reported)
    return point, book


def _actions(old, book):
    rows = []
    for key, action in book["actions"].items():
        if action["status"] != "applied" or old["actions"].get(key, {}).get("status") == "applied":
            continue
        kind, terms = action["action_type"], action["terms"]
        before, after = action["before_qty"], action["after_qty"]
        if kind == "split":
            _require(before * terms["numerator"] == after * terms["denominator"]
                     and action["cash_change_cents"] == 0, "SPLIT_MISMATCH")
        elif kind == "dividend":
            _require(before == after and before * terms["per_share_cents"] ==
                     action["cash_change_cents"], "DIVIDEND_MISMATCH")
        rows.append(deepcopy(action))
    return rows


def _fill_fees(manifest, fill):
    """Only split a ledger charge when independently pinned evidence explains the total."""
    from domains.execution.fills import fill_cost

    key = fill["fill_id"]
    fee = _units(fill["fee_cents"])
    details = manifest.get("fill_cost_inputs", {})
    if key not in details:
        return {"unclassified": fee} if fee else {}
    item = details[key]
    if manifest["mode"] == "trial":
        _fields(item, "source_ref published_at fill_sha256 commission_cents tax_cents", exact=True)
        _require(_text(item["source_ref"]) and digest(fill) == item["fill_sha256"]
                 and _time(fill["occurred_at"]) <= _time(item["published_at"]) <= _time(manifest["available_at"]),
                 "FEE_STATEMENT")
        commission, tax = _units(item["commission_cents"]), _units(item["tax_cents"])
        _require(commission + tax == fee, "FEE_DISCREPANCY")
        return {"commission":commission, "tax":tax}
    _fields(item, "fill policy reference", exact=True)
    actual = item["fill"]
    _fields(actual, "fill_id instrument_id side qty price_cents fee_cents fee_ref price_basis occurred_at source_ref account_id config_id mode currency")
    _require(all(digest(actual[k]) == digest(fill[k]) for k in
                 ("fill_id","instrument_id","side","qty","price_cents","fee_cents","fee_ref",
                  "price_basis","occurred_at","source_ref"))
             and all(actual[k] == manifest[k] for k in ("account_id","config_id","mode","currency")),
             "FEE_FILL_SCOPE")
    audited = fill_cost(actual, policy=item["policy"], reference=item["reference"],
                        as_of=manifest["available_at"])
    _require(audited["fee_cents"] == fee and audited["cash_change_cents"] == fill["cash_change_cents"],
             "FEE_CASH_CONFLICT")
    return {"commission":audited["commission_cents"], "tax":audited["tax_cents"]}


def _segment(old, book, start, end, events, manifest):
    lo, hi = old["event_upper_seq"], book["event_upper_seq"]
    changes = events[lo:hi]
    _require(not any(e["kind"] == "correction" for e in changes), "REVISION_REQUIRES_NEW_WINDOW")
    # Only newly effective economic movements count. 03 suppresses retransmissions.
    prior_ids = {m["event_id"] for m in old["movements"]}
    _require(all(_time(m["effective_at"]) > _time(old["as_of"]) for m in book["movements"]
                 if m["event_id"] not in prior_ids), "LATE_MOVEMENT_REQUIRES_NEW_WINDOW")
    fees = dict.fromkeys(_FEES, 0)
    flows, charges, fills, missing = [], [], [], []
    turnover = cash_change = flow = 0
    actions = _actions(old, book)
    for fid, fill in book["fills"].items():
        if fid in old["fills"]:
            continue
        _require(not manifest.get("fee_ref") or fill["fee_ref"] == manifest["fee_ref"],
                 "FEE_VERSION_CONFLICT")
        quantity = _units(fill["qty"], 1)
        amount = quantity * _units(fill["price_cents"], 1)
        fee = _units(fill["fee_cents"])
        turnover += amount
        cash_change += (-amount if fill["side"] == "BUY" else amount) - fee
        for kind, amount_cents in _fill_fees(manifest, fill).items():
            fees[kind] = fees.get(kind, 0) + amount_cents
        fills.append(deepcopy(fill))
    for event in changes:
        kind = event["kind"]
        if kind not in ("deposit", "withdraw", "fee"):
            continue
        amount = event["payload"]["amount_cents"]
        if kind == "fee":
            category = manifest["fee_types"].get(event["event_id"])
            if category is None:
                missing.append("fee_type:" + event["event_id"])
            else:
                _require(category in _FEES, "INVALID_FEE_TYPE_OR_DOUBLE_SLIPPAGE")
                fees[category] += amount
            charges.append(dict(event, fee_type=category))
            cash_change -= amount
        else:
            flow += amount if kind == "deposit" else -amount
            flows.append(event)
    total = book["fees_cents"] - old["fees_cents"]
    _require(sum(fees.values()) + sum(c["payload"]["amount_cents"] for c in charges
                                      if c["fee_type"] is None) == total, "FEE_DIFFERENCE")
    _require(flow == book["external_flow_cents"] - old["external_flow_cents"], "FLOW_DIFFERENCE")
    cash_change += flow + sum(a["cash_change_cents"] for a in actions)
    _require(old["cash_cents"] + cash_change == book["cash_cents"], "CASH_DIFFERENCE")
    if not manifest.get("fee_ref") or not manifest["fees_complete"]:
        missing.append("fees")
    if flows and (changes[-len(flows):] != flows or any(
            _time(e["occurred_at"]) != _time(end["as_of"]) for e in flows)):
        missing.append("valuation_at_external_flow")
    first, last = start["nav_cents"], end["nav_cents"]
    pnl = None
    if first is None or last is None:
        missing.append("valuation")
    else:
        pnl = last - first - flow
        if first <= 0 or last < 0 or last - flow < 0:
            missing.append("invalid_return_capital")
    return dict(start_at=start["as_of"], end_at=end["as_of"], start_nav_cents=first,
                end_nav_cents=last, flow_cents=flow, flows=deepcopy(flows), actions=actions,
                traded_cents=turnover, fills=fills, charges=deepcopy(charges), fees_cents=total,
                fee_breakdown=fees, recorded_pnl_cents=pnl, missing=missing)


def _growth(parts):
    """Exact factors, including when a rounded rate would miss a recovery."""
    net = gross = Fraction(1)
    for part in parts:
        pnl = part["recorded_pnl_cents"]
        net *= 1 + Fraction(pnl, part["start_nav_cents"])
        gross *= 1 + Fraction(pnl + part["fees_cents"], part["start_nav_cents"])
    return net, gross


def _period(parts):
    missing = sorted({reason for part in parts for reason in part["missing"]})
    sums = {k: sum(p[k] for p in parts) for k in ("flow_cents", "fees_cents", "traded_cents")}
    net = gross = net_pnl = gross_pnl = None
    if not missing:
        net_pnl = sum(p["recorded_pnl_cents"] for p in parts)
        gross_pnl = net_pnl + sums["fees_cents"]
        net, gross = _growth(parts)
        net, gross = _decimal(net - 1), _decimal(gross - 1)
    return dict(sums, start_at=parts[0]["start_at"], end_at=parts[-1]["end_at"],
                start_nav_cents=parts[0]["start_nav_cents"], end_nav_cents=parts[-1]["end_nav_cents"],
                net_return=net, gross_return=gross, net_pnl_cents=net_pnl, gross_pnl_cents=gross_pnl,
                status="partial" if missing else "ok", missing=missing, segments=parts)


def value_account(opening, events, audits, *, manifest, trusted, as_of):
    """Return source-bound valuations, flow-split TWR and gross/net P&L.

    manifest is a pinned 03 scope plus cut list, fee_ref (fill schedule),
    fee_types keyed by separate fee event ID, fees_complete, raw price_basis,
    optional fill_cost_inputs by fill ID (signed-off trial statement or
    X07 fill, policy and quote inputs). Missing allocation is unclassified,
    independent of whether the recorded total is complete,
    slippage_in_price=True and comparison references. The outer as_of is
    the report clock, manifest.as_of the economic end. Gross adds back only
    explicit recorded fees in each segment. Embedded costs stay in prices.
    """
    scope = _check_manifest(manifest, trusted, as_of)
    _fields(opening, _SCOPE + " strategy_ids")
    _require(all(opening[k] == v for k, v in scope.items()), "OPENING_SCOPE_CONFLICT")
    ids = opening["strategy_ids"]
    _require(type(ids) is list and ids and len(set(map(_text, ids))) == len(ids), "STRATEGY_SCOPE")
    cuts = manifest["cuts"]
    _require(type(audits) is list and len(audits) == len(cuts), "AUDIT_COUNT_CONFLICT")
    _require(type(events) is list and len(events) == manifest["event_upper_seq"], "EVENT_COVERAGE")
    for event in events:
        _fields(event, "kind event_id")
        _text(event["event_id"])
    missing, points, periods, parts, excluded = [], [], [], [], []
    for field in ("fee_ref", "benchmark_ref", "eligibility_ref"):
        if manifest.get(field) is None:
            missing.append(field)
        else:
            _text(manifest[field])
    if not manifest["fees_complete"]:
        missing.append("fees")
    previous = None
    for index, (cut, audit) in enumerate(zip(cuts, audits)):
        _fields(cut, "as_of event_upper_seq audit_digest period_end receivable_cents payable_cents",
                exact=True)
        seq = _units(cut["event_upper_seq"])
        _time(cut["as_of"])
        _require(type(cut["period_end"]) is bool and seq <= len(events), "INVALID_CUT")
        if index:
            _require(_time(cuts[index - 1]["as_of"]) < _time(cut["as_of"]) and
                     cuts[index - 1]["event_upper_seq"] <= seq, "DUPLICATE_OR_REVERSED_CUT")
        if audit is None:
            missing.append("audit:" + cut["as_of"])
            excluded.append(cut["as_of"])
            previous, parts = None, []
            continue
        point, book = _value_cut(opening, events, audit, cut, _time(manifest["available_at"]))
        missing.extend("price:" + i + "@" + cut["as_of"] for i in point["missing_prices"])
        if previous is not None:
            segment = _segment(previous, book, points[-1], point, events, manifest)
            _require(cut["period_end"] or segment["flows"], "UNEXPECTED_INTERMEDIATE_CUT")
            parts.append(segment)
            if cut["period_end"]:
                period = _period(parts)
                periods.append(period)
                missing.extend(period["missing"])
                parts = []
        # A missing intermediate cut invalidates its entire period. Resume
        # only from a verified period boundary, without bridging the gap.
        previous = book if previous is not None or cut["period_end"] else None
        points.append(point)
    _require(cuts[0]["period_end"] and cuts[-1]["period_end"] and
             _time(cuts[-1]["as_of"]) == _time(manifest["as_of"]) and
             cuts[-1]["event_upper_seq"] == len(events), "FINAL_CUT_CONFLICT")
    _require(set(manifest["fee_types"]) <= {e["event_id"] for e in events if e["kind"] == "fee"},
             "UNBOUND_FEE_EVENT")
    classified = {f["fill_id"] for period in periods for part in period["segments"] for f in part["fills"]}
    residual = set(manifest.get("fill_cost_inputs", {})) - classified
    if residual:
        # Missing cuts prevent valuation. Verify any remaining evidence against
        # an observed ledger fill without crediting an incomplete period.
        _require(excluded, "UNBOUND_FILL_COST")
        for audit in audits:
            if audit is None:
                continue
            available = audit["snapshot"]["fills"]
            for key in residual.intersection(available):
                _fill_fees(manifest, available[key])
                residual.remove(key)
        _require(not residual, "UNBOUND_FILL_COST")
    unclassified = any(part["fee_breakdown"].get("unclassified") for p in periods for part in p["segments"])
    result = dict(scope, **{k: manifest.get(k) for k in _BASIS.split()},
                  code_version="performance/1", execution_eligible=False,
                  source_ref=manifest["source_ref"], source_version=manifest["source_version"],
                  ledger_id=manifest["ledger_id"], event_upper_seq=len(events),
                  strategy_ids=sorted(ids), as_of=manifest["as_of"],
                  checked_at=as_of, manifest_digest=trusted["manifest"], fee_ref=manifest.get("fee_ref"),
                  status="partial" if missing else "ok", missing=sorted(set(missing)), excluded=excluded,
                  method="time_weighted", return_basis="net_total_return", dividend_basis="total_return",
                  cost_basis="explicit_fees_in_cash", unseparated_costs=["slippage_in_price"] + (["fill_fee_types"] if unclassified else []),
                  points=points, periods=periods)
    return {**result, "digest": digest(result)}
