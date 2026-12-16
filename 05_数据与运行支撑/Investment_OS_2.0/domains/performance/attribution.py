"""S07-10..13. Pure, read-only consumers of valuation.value_account.

Use the complete account window (first point exclusive, last inclusive).
trusted = {"series": digest(account), "packet": digest(packet)} is supplied
independently by the host, which verifies identity, provenance and revisions.
Every versioned packet carries run_id, ledger_id, event_upper_seq,
account_digest (= account["digest"]), source_ref, source_version, published_at,
available_at and read_at. as_of is the separate review clock. The account
digest covers every intermediate cut, fill and cash movement. All amounts are
USD cents, ratios are decimal strings, positive costs reduce performance.
"""
from copy import deepcopy
from fractions import Fraction
from itertools import combinations
import re

from domains.control.contracts import _require, _text, _time, digest
from domains.execution.admission import _fields, _pin, _units
from .returns import _read
from .valuation import _decimal, _period


_ID = "schema_version run_id ledger_id account_id config_id position_id mode currency"
_CUT = "run_id ledger_id event_upper_seq account_digest"


def _rows(value):
    _require(type(value) is list and all(type(r) is dict for r in value), "ROWS_REQUIRED")
    return value


def _unique(rows, key):
    indexed = {}
    for row in _rows(rows):
        name = _text(row.get(key))
        _require(name not in indexed, "DUPLICATE_" + key.upper())
        indexed[name] = row
    return indexed


def _signed(n):
    _require(type(n) is int, "INTEGER_CENTS_REQUIRED")
    return n


def _number(value):
    _require(re.fullmatch(r"-?(?:0|[1-9][0-9]{0,35})(?:\.[0-9]{1,60})?", _text(value)),
             "INVALID_DECIMAL")
    return Fraction(value)


def _verify(row):
    _fields(row, "digest")
    _require(row["digest"] == digest({k: v for k, v in row.items() if k != "digest"}),
             "CONTENT_REVISED")


def _binding(account):
    return dict(run_id=account["run_id"], ledger_id=account["ledger_id"],
                event_upper_seq=account["event_upper_seq"], account_digest=account["digest"])


def _same_scope(account, row):
    for key in (_ID + " scope").split():
        _require(key not in row or row[key] == account[key], "SCOPE_CONFLICT")
    if "strategy_id" in row:
        _require(row["strategy_id"] in account["strategy_ids"], "STRATEGY_CONFLICT")
    if "strategy_ids" in row:
        _require(row["strategy_ids"] == account["strategy_ids"], "STRATEGY_CONFLICT")


def _bound(account, row):
    _fields(row, _CUT)
    _units(row["event_upper_seq"])
    _require(all(row[k] == v for k, v in _binding(account).items()), "LEDGER_CUT_CONFLICT")
    _same_scope(account, row)
    if "as_of" in row:
        _require(_time(row["as_of"]) == _time(account["as_of"]), "CUTOFF_CONFLICT")
    if "snapshot_digest" in row:
        _require(row["snapshot_digest"] == account["points"][-1]["snapshot_digest"],
                 "SNAPSHOT_CONFLICT")
    if "valuation_digest" in row:
        _require(row["valuation_digest"] == account["digest"], "VALUATION_CONFLICT")


def _window(account, packet, trusted, as_of):
    # S07-06 checks the pinned series, points, segment arithmetic and clocks.
    _read(account, trusted, as_of)
    _pin(trusted, "packet", packet)
    _bound(account, packet)
    _require(packet.get("status", "ok") == "ok" and packet.get("failure") is None,
             "SOURCE_FAILURE")
    _fields(packet, "source_ref source_version published_at available_at read_at")
    _text(packet["source_ref"])
    _text(packet["source_version"])
    _require(_time(account["checked_at"]) <= _time(packet["published_at"])
             <= _time(packet["available_at"]) <= _time(packet["read_at"]) <= _time(as_of),
             "EVIDENCE_TIME")
    parts = [s for p in account["periods"] for s in p["segments"]]
    points = account["points"]
    for point in points:
        _fields(point, "cash_cents positions marks")
        _units(point["cash_cents"])
        _require(type(point["positions"]) is dict, "POSITIONS_REQUIRED")
        for instrument, data in point["positions"].items():
            _text(instrument)
            _fields(data, "qty")
            _units(data["qty"], 1)
    seen, seqs = set(), set()
    for left, right, part in zip(points, points[1:], parts):
        _fields(part, "fills charges actions flows")
        fees = traded = flow = 0
        for key in ("fills", "charges", "flows"):
            for row in _rows(part[key]):
                _fields(row, "event_id seq occurred_at")
                _same_scope(account, row)
                eid, seq = _text(row["event_id"]), _units(row["seq"], 1)
                _require(eid not in seen and seq not in seqs, "DUPLICATE_EVENT")
                _require(left["event_upper_seq"] < seq <= right["event_upper_seq"] and
                         _time(left["as_of"]) < _time(row["occurred_at"]) <= _time(right["as_of"]),
                         "EVENT_OUTSIDE_SEGMENT")
                seen.add(eid)
                seqs.add(seq)
                if key == "fills":
                    fees += _units(row.get("fee_cents"))
                    traded += _units(row.get("qty"), 1) * _units(row.get("price_cents"), 1)
                else:
                    _fields(row, "kind payload")
                    _fields(row["payload"], "amount_cents")
                    amount = _units(row["payload"]["amount_cents"], 1)
                    if key == "charges":
                        _require(row["kind"] == "fee", "UNKNOWN_CHARGE")
                        fees += amount
                    else:
                        _require(row["kind"] in ("deposit", "withdraw")
                                 and _time(row["occurred_at"]) == _time(right["as_of"]), "FLOW_TIMING")
                        flow += amount if row["kind"] == "deposit" else -amount
        _require(fees == part["fees_cents"] and flow == part["flow_cents"]
                 and traded == part["traded_cents"], "EVENT_TOTALS_CONFLICT")
    window = _period(parts)
    window["fills_by_id"] = _unique(_events(window, "fills"), "fill_id")
    for fill in window["fills_by_id"].values():
        for key in ("order_id", "instrument_id", "source_ref"):
            _text(fill.get(key))
        _require(fill.get("side") in ("BUY", "SELL") and fill.get("status") == "confirmed"
                 and fill.get("price_basis") == "raw", "FILL_EVIDENCE")
    return window


def _result(feature, account, packet, as_of, gaps, **fields):
    body = {k: account[k] for k in (_ID + " scope strategy_ids").split()}
    body.update(_binding(account), feature=feature, code_version="performance/1",
                start_at=account["points"][0]["as_of"], as_of=account["as_of"],
                valuation_digest=account["digest"],
                snapshot_digest=account["points"][-1]["snapshot_digest"],
                checked_at=as_of, source_ref=packet["source_ref"],
                source_version=packet["source_version"], packet_digest=digest(packet),
                execution_eligible=False, status="partial" if gaps else "ok",
                gaps=sorted(set(gaps)))
    body.update(fields)
    return deepcopy(dict(body, digest=digest(body)))


def _events(window, key):
    return [row for part in window["segments"] for row in _rows(part[key])]


def security_contributions(account, packet, *, trusted, as_of):
    """S07-10. Gross stock P&L already includes price impact and distributions.

    securities has one row per permanent ID. sector is None or a classification
    effective and available by window open. Split the window for reclassifications.
    Sector and stock tables are alternative views of the same dollars.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "securities cash_pnl_cents unallocated_fee_cents")
    rows = _unique(packet["securities"], "instrument_id")
    covered = {i for p in account["points"] for i in p["positions"]}
    covered.update(f["instrument_id"] for f in window["fills_by_id"].values())
    covered.update(_text(a.get("instrument_id")) for a in _events(window, "actions"))
    _require(rows.keys() == covered, "SECURITY_COVERAGE")
    unassigned = _units(packet["unallocated_fee_cents"])
    cash = _signed(packet["cash_pnl_cents"])
    sectors, stocks, gaps = {}, {}, []
    for instrument, row in rows.items():
        _same_scope(account, row)
        _fields(row, "gross_pnl_cents fee_cents sector source_ref")
        _text(row["source_ref"])
        sector = row["sector"]
        if sector is None:
            name = "unknown"
        else:
            _fields(sector, "name effective_at available_at source_ref")
            _require(sector.get("instrument_id", instrument) == instrument, "SECTOR_ID_CONFLICT")
            _text(sector["source_ref"])
            name = _text(sector["name"])
            _require(max(_time(sector["effective_at"]), _time(sector["available_at"]))
                     <= _time(window["start_at"]), "FUTURE_SECTOR")
        if name == "unknown":
            gaps.append("unknown_sector:" + instrument)
        net = _signed(row["gross_pnl_cents"]) - _units(row["fee_cents"])
        stocks[instrument] = dict(row, net_pnl_cents=net)
        sectors[name] = sectors.get(name, 0) + net
    _require(sum(r["fee_cents"] for r in rows.values()) + unassigned == window["fees_cents"],
             "FEE_RECONCILIATION")
    attributed = cash + sum(sectors.values()) - unassigned
    residual = window["net_pnl_cents"] - attributed
    if residual:
        gaps.append("unexplained_pnl")
    return _result("S07-10", account, packet, as_of, gaps, securities=stocks,
                   sector_net_cents=sectors, cash_pnl_cents=cash, unallocated_fee_cents=unassigned,
                   attributed_cents=attributed, residual_cents=residual,
                   net_pnl_cents=window["net_pnl_cents"], basis="absolute_only")


def _prices(point):
    marks = _unique(point["marks"], "instrument_id")
    _require(marks.keys() == point["positions"].keys(), "MISSING_MARKS")
    prices = {}
    for i, mark in marks.items():
        _fields(mark, "price_basis price_cents as_of")
        _require(mark["price_basis"] == "raw" and _time(mark["as_of"]) == _time(point["as_of"]),
                 "MARK_BASIS")
        prices[i] = _units(mark["price_cents"], 1)
    return prices


def _ownership(point, ids):
    positions = {s: {} for s in ids}
    for instrument, row in point["positions"].items():
        _fields(row, "qty by_strategy")
        owners = row["by_strategy"]
        _require(type(owners) is dict and owners.keys() <= positions.keys()
                 and sum(_units(n, 1) for n in owners.values()) == _units(row["qty"], 1),
                 "INVALID_OWNERSHIP")
        for s, qty in owners.items():
            positions[s][instrument] = qty
    return positions


def _change(holdings, instrument, delta):
    new = holdings.get(instrument, 0) + delta
    _require(new >= 0, "STRATEGY_POSITION_DEFICIT")
    if new:
        holdings[instrument] = new
    else:
        holdings.pop(instrument)


def _nav(cash, positions, prices):
    _require(positions.keys() <= prices.keys(), "UNPRICED_POSITION")
    return cash + sum(qty * prices[i] for i, qty in positions.items())


def strategy_contributions(account, packet, *, trusted, as_of):
    """S07-11. Reconcile virtual cash and positions to actual fills and both cuts.

    opening_cash_cents, closing_cash_cents and closing_positions are maps by
    strategy_id. cash_allocations maps each fee/deposit/withdrawal event_id
    to positive cents by strategy. A fee can remain partly unassigned.
    transfers are approved virtual moves after a specified 03 sequence.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "opening_cash_cents closing_cash_cents closing_positions cash_allocations "
            "transfers allocation_rule_ref")
    ids = account["strategy_ids"]
    first, last = account["points"][0], account["points"][-1]
    for key in ("opening_cash_cents", "closing_cash_cents", "closing_positions"):
        _require(type(packet[key]) is dict and packet[key].keys() == set(ids), "STRATEGY_COVERAGE")
    _require(not _events(window, "actions"), "ACTION_SPLIT_REQUIRED")
    for point in (first, last):
        values = _prices(point)
        market = sum(_units(v["qty"], 1) * values[i] for i, v in point["positions"].items())
        _require(point["nav_cents"] == point["cash_cents"] + market, "ACCRUAL_SPLIT_REQUIRED")
    holdings = _ownership(first, ids)
    cash = {s: _units(v) for s, v in packet["opening_cash_cents"].items()}
    _require(sum(cash.values()) == first["cash_cents"], "OPENING_CASH")
    prices = _prices(first)
    opening = {s: _nav(cash[s], holdings[s], prices) for s in ids}
    fees = dict.fromkeys(ids, 0)
    flows = dict.fromkeys(ids, 0)
    fills = window["fills_by_id"]
    transfers = _unique(packet["transfers"], "transfer_id")
    allocations = packet["cash_allocations"]
    _require(type(allocations) is dict, "CASH_ALLOCATIONS_REQUIRED")
    if fills or transfers or any(allocations.values()) or packet["allocation_rule_ref"] is not None:
        _text(packet["allocation_rule_ref"])
    events = _unique(_events(window, "charges") + _events(window, "flows"), "event_id")
    _require(allocations.keys() == events.keys(), "CASH_EVENT_COVERAGE")
    shared = residual = 0
    actions = [(e["seq"], 0, e) for e in [*fills.values(), *events.values()]]
    for transfer in transfers.values():
        _same_scope(account, transfer)
        _fields(transfer, "after_seq occurred_at from_strategy to_strategy instrument_id "
                "qty price_cents valuation_ref approval_ref")
        seq = _units(transfer["after_seq"])
        _require(first["event_upper_seq"] <= seq <= last["event_upper_seq"] and
                 _time(transfer["occurred_at"]) > _time(first["as_of"]), "TRANSFER_CUT")
        actions.append((seq, 1, transfer))
    previous = _time(first["as_of"])
    for _, is_transfer, row in sorted(actions, key=lambda a: (a[0], a[1])):
        when = _time(row["occurred_at"])
        _require(previous <= when <= _time(last["as_of"]), "EVENT_ORDER")
        previous = when
        if is_transfer:
            seller, buyer = row["from_strategy"], row["to_strategy"]
            _require(seller in ids and buyer in ids and seller != buyer, "TRANSFER_OWNER")
            _text(row["approval_ref"])
            _text(row["valuation_ref"])
            i = _text(row["instrument_id"])
            qty = _units(row["qty"], 1)
            value = qty * _units(row["price_cents"], 1)
            _require(row.get("credit_cents") == row.get("debit_cents") == value
                     and type(row["credit_cents"]) is type(row["debit_cents"]) is int,
                     f"UNBALANCED_TRANSFER expected_each_cents={value}")
            _change(holdings[seller], i, -qty)
            _change(holdings[buyer], i, qty)
            cash[seller] += value
            cash[buyer] -= value
        elif "fill_id" in row:
            _fields(row, "allocations")
            legs = _unique(row["allocations"], "strategy_id")
            _require(legs.keys() <= cash.keys()
                     and sum(_units(x.get("qty"), 1) for x in legs.values()) == row["qty"]
                     and sum(_units(x.get("fee_cents")) for x in legs.values()) == row["fee_cents"],
                     "FILL_ALLOCATION")
            for sid, leg in legs.items():
                qty = leg["qty"] if row["side"] == "BUY" else -leg["qty"]
                _change(holdings[sid], row["instrument_id"], qty)
                cash[sid] -= qty * row["price_cents"] + leg["fee_cents"]
                fees[sid] += leg["fee_cents"]
        else:
            split = allocations[row["event_id"]]
            _require(type(split) is dict and split.keys() <= cash.keys(), "CASH_ALLOCATION")
            remainder = _units(row["payload"]["amount_cents"]) - sum(_units(x) for x in split.values())
            charge = row["kind"] == "fee"
            _require(remainder >= 0 and (charge or remainder == 0), "CASH_ALLOCATION_MISMATCH")
            if charge:
                shared += row["payload"]["amount_cents"]
                residual += remainder
            for sid, amount in split.items():
                if charge:
                    fees[sid] += amount
                    cash[sid] -= amount
                else:
                    change = amount if row["kind"] == "deposit" else -amount
                    cash[sid] += change
                    flows[sid] += change
        _require(min(cash.values()) >= 0, "STRATEGY_CASH_DEFICIT")
    prices = _prices(last)
    if not transfers:
        _require(holdings == _ownership(last, ids), "CLOSING_OWNERSHIP")
    rows = {}
    for sid in ids:
        expected = packet["closing_positions"][sid]
        _require(type(expected) is dict and all(_units(n, 1) for n in expected.values())
                 and holdings[sid] == expected and cash[sid] == _units(packet["closing_cash_cents"][sid]),
                 "VIRTUAL_BOOK_CONFLICT")
        nav = _nav(cash[sid], holdings[sid], prices)
        rows[sid] = dict(strategy_id=sid, cash_cents=cash[sid], positions=holdings[sid],
                         nav_cents=nav, opening_nav_cents=opening[sid], flow_cents=flows[sid],
                         fee_cents=fees[sid], net_pnl_cents=nav - opening[sid] - flows[sid])
    _require(all(sum(h.get(i, 0) for h in holdings.values()) == p["qty"]
                 for i, p in last["positions"].items()) and sum(cash.values()) - residual == last["cash_cents"]
             and sum(fees.values()) + residual == window["fees_cents"] and sum(flows.values()) == window["flow_cents"]
             and sum(r["nav_cents"] for r in rows.values()) - residual == last["nav_cents"]
             and sum(r["net_pnl_cents"] for r in rows.values()) - residual == window["net_pnl_cents"],
             "ACCOUNT_RECONCILIATION")
    return _result("S07-11", account, packet, as_of, ["unallocated_fee"] if residual else [],
                   strategies=rows, shared_cost_cents=shared, unallocated_fee_cents=residual,
                   residual_cents=-residual, net_pnl_cents=window["net_pnl_cents"],
                   transfers=transfers, fill_ids=list(fills), allocation_rule_ref=packet["allocation_rule_ref"])


def _overlap(exposures, limit):
    """Squared Pearson correlations avoid rounding at a frozen threshold."""
    centered = {}
    gaps, pairs = [], []
    for name, values in exposures.items():
        mean = sum(values) / len(values)
        centered[name] = [v - mean for v in values]
    norms = {k: sum(x*x for x in xs) for k, xs in centered.items()}
    for name, norm in norms.items():
        if not norm:
            gaps.append("constant_exposure:" + name)
    for a, b in combinations(centered, 2):
        if not norms[a] or not norms[b]:
            continue
        dot = sum(x*y for x, y in zip(centered[a], centered[b]))
        r2 = dot**2 / (norms[a] * norms[b])
        pairs.append(dict(left=a, right=b, correlation_squared=_decimal(r2)))
        if r2 >= limit**2:
            gaps.append(f"overlap:{a}:{b}")
    return pairs, gaps


def factor_attribution(account, packet, *, trusted, as_of):
    """S07-12. Frozen holdings model, no regression or factor construction.

    Supply historical exposures per opening instrument and period simple
    returns per versioned factor. Weight with raw opening values / NAV.
    Cash has zero exposure. Trading, fees and unexplained effects remain
    in the residual. Diagnostics are cross-sectional, never causal.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "model frozen_at min_samples max_abs_correlation factors exposures")
    start, end = _time(window["start_at"]), _time(window["end_at"])
    _require(packet["model"] == "opening_holdings" and _time(packet["frozen_at"]) <= start,
             "MODEL_NOT_FROZEN")
    threshold = _number(packet["max_abs_correlation"])
    _require(0 < threshold <= 1, "CORRELATION_LIMIT")
    minimum = _units(packet["min_samples"], 2)
    factors = _unique(packet["factors"], "factor_id")
    _require(factors, "MISSING_FACTOR_DEFINITIONS")
    returns = {}
    for name, row in factors.items():
        _same_scope(account, row)
        _fields(row, "definition_ref source_ref start_at end_at available_at simple_return")
        _text(row["definition_ref"])
        _text(row["source_ref"])
        _require(_time(row["start_at"]) == start and _time(row["end_at"]) == end
                 <= _time(row["available_at"]) <= _time(packet["published_at"]), "FACTOR_WINDOW")
        returns[name] = _number(row["simple_return"])
    first = account["points"][0]
    prices = _prices(first)
    samples = _unique(packet["exposures"], "instrument_id")
    _require(samples.keys() == prices.keys(), "EXPOSURE_COVERAGE")
    columns = {k: [] for k in factors}
    weights = {}
    for i, sample in samples.items():
        _same_scope(account, sample)
        _fields(sample, "as_of available_at source_ref values")
        _text(sample["source_ref"])
        _require(_time(sample["as_of"]) <= _time(sample["available_at"]) <= start,
                 "EXPOSURE_LOOKAHEAD")
        _require(type(sample["values"]) is dict and sample["values"].keys() == factors.keys(),
                 "MODEL_COLUMNS")
        weights[i] = Fraction(prices[i] * _units(first["positions"][i]["qty"], 1), first["nav_cents"])
        for k in factors:
            columns[k].append(_number(sample["values"][k]))
    pairs, gaps = _overlap(columns, threshold) if weights else ([], [])
    if len(weights) < minimum:
        gaps.append("insufficient_sample")
    if _events(window, "flows"):
        gaps.append("split_at_external_flows")
    exposure = {k: sum((w*x for w, x in zip(weights.values(), xs)), Fraction())
                for k, xs in columns.items()}
    contributions = {k: exposure[k] * returns[k] for k in factors}
    observed = Fraction(window["net_pnl_cents"], first["nav_cents"])
    return _result("S07-12", account, packet, as_of, gaps, model=packet["model"], causal=False,
                   factor_returns={k: v["simple_return"] for k, v in factors.items()},
                   min_samples=minimum, max_abs_correlation=packet["max_abs_correlation"],
                   definitions={k: v["definition_ref"] for k, v in factors.items()},
                   sample_size=len(samples), correlations=pairs, net_return=window["net_return"],
                   weights={k: _decimal(v) for k, v in weights.items()},
                   exposure={k: _decimal(v) for k, v in exposure.items()},
                   contribution=None if gaps else {k: _decimal(v) for k, v in contributions.items()},
                   residual_return=None if gaps else _decimal(observed - sum(contributions.values())))


def _quote(row, instrument, earliest, latest):
    _fields(row, "source_ref as_of available_at price_cents price_basis")
    _text(row["source_ref"])
    _require(row.get("instrument_id", instrument) == instrument and row.get("currency", "USD") == "USD"
             and row["price_basis"] == "raw"
             and earliest <= _time(row["as_of"]) <= _time(row["available_at"]) <= latest,
             "QUOTE_TIME_OR_BASIS")
    return _units(row["price_cents"], 1)


def implementation_shortfall(account, packet, *, trusted, as_of):
    """S07-13. Confirmed orders, one raw decision quote per order.

    arrival and opportunity are quotes or explicit None. opportunity is the
    reference at expiry/cancellation for an unfilled balance. Positive costs
    are adverse for either side. This diagnostic never debits NAV.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "orders orders_complete")
    _require(packet["orders_complete"] is True, "ORDER_COVERAGE_UNVERIFIED")
    orders = _unique(packet["orders"], "order_id")
    fills = window["fills_by_id"]
    by_order = {k: [] for k in orders}
    for fill in fills.values():
        _require(fill["order_id"] in orders, "FILL_WITHOUT_ORDER")
        by_order[fill["order_id"]].append(fill)
    gaps, costs = [], {}
    covered = 0
    for key, order in orders.items():
        _same_scope(account, order)
        _fields(order, "instrument_id side qty decision_at decision arrival opportunity "
                "end_at status source_ref")
        _text(order["source_ref"])
        _text(order["instrument_id"])
        _require(order["side"] in ("BUY", "SELL"), "INVALID_SIDE")
        sign = 1 if order["side"] == "BUY" else -1
        start, end = _time(order["decision_at"]), _time(order["end_at"])
        _require(_time(window["start_at"]) <= start <= end <= _time(window["end_at"]),
                 "ORDER_WINDOW")
        ref = _quote(order["decision"], order["instrument_id"], start, start)
        records = by_order[key]
        filled = fee = price = 0
        first = end
        for fill in records:
            when = _time(fill["occurred_at"])
            _require(fill["instrument_id"] == order["instrument_id"] and fill["side"] == order["side"]
                     and start < when <= end, "FILL_ORDER_CONFLICT")
            first = min(first, when)
            filled += fill["qty"]
            price += sign * (fill["price_cents"] - ref) * fill["qty"]
            fee += fill["fee_cents"]
        remaining = _units(order["qty"], 1) - filled
        _require(remaining >= 0 and ((not remaining and order["status"] == "filled")
                 or (remaining and order["status"] in ("cancelled", "expired"))
                 or (not filled and order["status"] == "rejected")), "ORDER_NOT_FINAL_OR_OVERFILLED")
        delay, execution, opportunity = 0, 0, 0
        if order["arrival"] is not None:
            arrival = _quote(order["arrival"], order["instrument_id"], start, first)
            delay = sign * (arrival - ref) * filled
            execution = price - delay
        elif filled:
            delay = execution = None
            gaps.append("arrival:" + key)
        if remaining:
            if order["opportunity"] is None:
                opportunity = None
                gaps.append("opportunity:" + key)
            else:
                mark = _quote(order["opportunity"], order["instrument_id"], end, end)
                opportunity = sign * (mark - ref) * remaining
        else:
            _require(order["opportunity"] is None, "NO_UNFILLED_BALANCE")
        known = price + fee + (opportunity if opportunity is not None else 0)
        covered += known
        costs[key] = dict(instrument_id=order["instrument_id"], side=order["side"],
                          status=order["status"], fill_ids=[r["fill_id"] for r in records],
                          filled_qty=filled, unfilled_qty=remaining, fee_cents=fee,
                          price_cost_cents=price, delay_cents=delay, execution_cents=execution,
                          opportunity_cents=opportunity, covered_cents=known)
    other = window["fees_cents"] - sum(v["fee_cents"] for v in costs.values())
    _require(other >= 0, "FEE_CONFLICT")
    complete = all(r["opportunity_cents"] is not None for r in costs.values())
    return _result("S07-13", account, packet, as_of, gaps, orders=costs, basis="decision_price",
                   fill_ids=sorted(fills), non_fill_fees_cents=other, covered_cents=covered,
                   total_cost_cents=covered if complete else None, nav_adjustment_cents=0)
