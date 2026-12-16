"""Synthetic, fixed statements. No matching engine, data download or account writes."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.execution.ledger import reconcile, replay
from domains.execution.pretrade import assess_plan
from domains.performance.service import review_account
from domains.performance.valuation import value_account
from domains.quant.netting import net_targets
from test_execution_admission import START, DECISION, OPEN, NOW, END, book, order
from test_execution_exposure import position, quote
from test_execution_pretrade import inputs as risk_inputs
from test_performance_returns import convention, rates
from test_quant_netting import inputs as target_inputs


A, B = "sec1", "sec2"
CLOSE = "2025-03-10T19:55:00Z"
SCOPE = dict(schema_version="1.0.0", account_id="account1", position_id="pos1",
             config_id="config1", currency="USD", run_id="run1", mode="trial")


def later(minute):
    return f"2025-03-10T20:{minute:02d}:00Z"


def proof(key, when):
    return dict(SCOPE, source_ref=key, source_version="1", published_at=when,
                available_at=when, read_at=when)


def targets(carry):
    data = target_inputs(6, 0)
    req, acct = data["request"], data["account"]
    req.update(account_id="account1", decision_at=DECISION, earliest_execution_at=OPEN)
    for row in (acct, data["portal"], *data["strategies"]):
        row.update(account_id="account1", published_at=START, available_at=START, read_at=START,
                   expires_at=END)
    acct["positions"][B] = 0
    acct["prices_cents"][B] = 1000
    if carry:
        acct["frozen_cents"] = 2004
        acct["pending"] = [dict(order_id="order-L-sec2", account_id="account1", instrument_id=B,
                                side="BUY", status="open", remaining=2, reserved_cents=2004,
                                available_at=START, expires_at=END)]
    for row, qty in zip(data["strategies"], [2, 3], strict=True):
        row["positions"][B] = dict(actual=0, target=qty, reason="fixture")
    req["inputs_sha256"] = digest([data["portal"], acct, data["strategies"]])
    return data


def risk_packet(target_id, carry):
    account = book(positions=[position(4), position(3, sid="S")], strategy_ids=["L", "S"],
                   cash_cents=13000, available_cents=13000, settled_cents=13000,
                   nav_cents=20000, peak_nav_cents=20000)
    rows = [order(sid, i, side=side, qty=qty, fee_cents=fee, config_id="config1", target_id=target_id)
            for sid, i, side, qty, fee in (("S", A, "SELL", 1, 3), ("S", B, "BUY", 3, 6),
                                           ("L", B, "BUY", 2, 4))]
    if carry:
        rows.pop()
        for row in rows:
            row["account_version"] = 2
        account.update(version=2, available_cents=10996, frozen_cents=2004, pending=[dict(
            order_id="order-L-sec2", account_id="account1", instrument_id=B, side="BUY", status="open",
            price_cents=1000, remaining={"L": 2}, remaining_qty=2, remaining_fee_cents=4,
            available_at=START, expires_at=END)])
    risk = risk_inputs(rows, account=account, quotes=[quote(A), quote(B)])
    for key, record in risk["reports"].items():
        record.update(published_at=DECISION, available_at=DECISION, received_at=DECISION)
        risk["trusted"]["reports"][key] = digest(record)
    for policy in risk["policies"]:
        policy["config_id"] = "config1"
        risk["trusted"]["policies"][policy["strategy_id"]] = digest(policy)
    return risk


def statement(start, events, when, positions, cash, nav, fees, fills, unsettled, frozen=0, pending=None):
    snap = replay(start, events, as_of=when, event_upper_seq=len(events))
    receipt = dict(proof("statement-" + when, when), as_of=when, cash_cents=cash, positions=positions,
                   nav_cents=nav, fees_cents=fees, fills=fills, frozen_cents=frozen,
                   unsettled_cents=unsettled, open_orders=pending or {})
    marks = [dict(proof("mark-" + key + when, when), as_of=when, price_cents=1000,
                  price_basis="raw", instrument_id=key) for key in positions]
    return reconcile(start, events, snapshot=snap, authority=receipt, marks=marks, checked_at=when,
                     trusted=dict(history_digest=digest([start, events]), marks_digest=digest(marks),
                                  authority_digest=digest(receipt)))


def history(carry, tail, stale):
    lots = [dict(strategy_id=s, instrument_id=A, qty=n, cost_cents=n * 1000)
            for s, n in (("L", 4), ("S", 3))]
    start = dict(proof("book1", START), as_of=START, instruments={A: "AAA", B: "BBB"}, cash_cents=13000,
                 strategy_ids=["L", "S"], lots=lots, orders=[], unsettled=[], calendar_ref="cal", cost_method="FIFO")
    events, fills = [], {}
    def add(kind, **payload):
        seq = len(events) + 1
        when = f"2025-03-10T14:0{int(stale)}:{seq:02d}Z"
        if carry and seq == 1:
            when = START
        events.append(dict(proof("book-" + str(seq), when), seq=seq, revision=1, event_id=f"e{seq}",
                           kind=kind, occurred_at=when, payload=payload))
    for s, i, side, qty, fee in (("L", B, "BUY", 2, 4), ("S", A, "SELL", 1, 3), ("S", B, "BUY", 3, 6)):
        add("reserve", instrument_id=i, order_id=f"order-{s}-{i}", side=side, qty=qty,
            demands={s: qty}, price_cents=1000, fee_cents=fee)
    for key, s, i, side, qty, fee in (("f1", "S", A, "SELL", 1, 3), ("f2", "S", B, "BUY", 2, 4),
                                      ("f3", "L", B, "BUY", 2, 4), ("f4", "S", B, "BUY", 1, 2)):
        row = dict(instrument_id=i, order_id=f"order-{s}-{i}", side=side, price_cents=1000,
                   qty=qty, fee_cents=fee)
        fills[key] = row
        add("fill", **row, fill_id=key, price_basis="raw", fee_ref="fees", status="confirmed",
            settle_at="2025-03-11T14:00:00Z")
    if carry:
        first = statement(start, events[:1], START, {A: 7}, 13000, 20000, 0, {}, 0, 2004, {"order-L-sec2": 2})
    else:
        first = statement(start, [], START, {A: 7}, 13000, 20000, 0, {}, 0)
    if tail in ("open", "cancel"):
        events.pop()
        fills.pop("f4")
        if tail == "cancel":
            add("cancel", order_id="order-S-sec2", status="confirmed")
        last = statement(start, events, CLOSE, {A: 6, B: 4}, 9989, 19989, 11, fills, 997,
                         1002 if tail == "open" else 0, {"order-S-sec2": 1} if tail == "open" else {})
    else:
        if tail == "repeat":
            events.append(dict(events[-1], seq=8, event_id="e8"))
        last = statement(start, events, CLOSE, {A: 6, B: 5}, 8987, 19987, 13, fills, 997)
    cuts = [dict(as_of=a["snapshot"]["as_of"], event_upper_seq=a["snapshot"]["event_upper_seq"],
                 audit_digest=a["digest"], receivable_cents=0, payable_cents=0, period_end=True)
            for a in (first, last)]
    manifest = dict(SCOPE, ledger_id=digest(SCOPE), cuts=cuts, as_of=CLOSE, event_upper_seq=len(events),
                    source_ref="analysis", source_version="1", available_at=later(1), price_basis="raw",
                    fee_ref="fees", fees_complete=True, slippage_in_price=True, fee_types={},
                    scope="nasdaq_common", valuation_basis="close", cost_policy="fees",
                    benchmark_ref="market", eligibility_ref="universe")
    return dict(opening=start, events=events, audits=[first, last], manifest=manifest)


def setup(carry, tail, stale):
    planning = targets(carry)
    plan = net_targets(**planning)
    risk = risk_packet(plan["target_id"], carry)
    decision = assess_plan(**risk)
    assert decision["decision"] == "allow", decision["reason"]
    data = history(carry, tail, stale)
    trusted = dict(manifest=digest(data["manifest"]))
    series = value_account(**data, trusted=trusted, as_of=later(2))
    trusted["series"] = digest(series)
    end = data["audits"][-1]["snapshot"]
    common = dict(run_id="run1", ledger_id=end["ledger_id"], account_digest=series["digest"],
                  event_upper_seq=len(data["events"]), source_version="1")
    def packet(i, **body):
        return dict(common, source_ref=f"proof-{i}", published_at=later(i),
                    available_at=later(i), read_at=later(i), **body)

    virtual = packet(3, opening_cash_cents={"L": 6000, "S": 7000}, closing_cash_cents={"L": 3996, "S": 4991},
                     closing_positions={"L": {A: 4, B: 2}, "S": {A: 2, B: 3}},
                     cash_allocations={}, transfers=[], allocation_rule_ref="03_explicit")
    if tail in ("open", "cancel"):
        virtual["closing_cash_cents"]["S"] = 5993
        virtual["closing_positions"]["S"][B] = 2
    frozen = dict(path="combined", strategy_ids=["L", "S"], config_id="config1", frozen_at=START,
                  start_at=START, end_at=CLOSE, benchmark_ref="market", eligibility_ref="universe",
                  cost_policy="fees", source_ref="frozen", source_version="1", conditions=["fixed"])
    chain, prev = {}, None
    for name, available, pin in (("score", DECISION, digest(risk["reports"])),
                                 ("target", DECISION, plan["target_id"]),
                                 ("risk", NOW, digest(decision)),
                                 ("execution", CLOSE, end["history_digest"])):
        chain[name] = dict(common, source_ref=name, source_sha256=pin, record_id=name, stage=name,
                           parent_id=prev, status="sealed", available_at=available)
        prev = name
    chain["execution"]["fill_ids"] = ["f1", "f2", "f3", "f4"]
    if tail in ("open", "cancel"):
        chain["execution"]["fill_ids"].pop()
    comparison = packet(4, benchmarks={}, chain=chain, frozen=frozen)
    config = dict(config_id="config1", source_version="1", source_ref="policy", available_at=START)
    assumptions = dict(config, matching_rule="observed", price_basis="raw", cost_policy="fees")
    metrics = dict(convention=convention(series), rates=rates(series), policy=None)
    content = packet(5, config=config, metric_inputs=metrics, execution_assumptions=assumptions, issues=[],
                     steps=["readback"], code_ref="fixture", refresh_failure=None, last_verified_at=later(4))
    evidence = dict(valued_at=later(2), comparison=comparison, report=content, attribution=dict(strategies=virtual))
    trusted["evidence"] = digest(evidence)
    data.update(evidence=evidence, trusted=trusted, as_of=later(6))
    return dict(planning=planning, risk=risk, decision=decision, inputs=data)


def delivery(args):
    source = args["inputs"]
    source["trusted"]["evidence"] = digest(source["evidence"])
    report = review_account(**source)
    end = source["audits"][-1]["snapshot"]
    cfg = dict(account_id="account1", config_id="config1", strategy_id="combined", mode="trial",
               currency="USD", status="effective", budget="200.00", effective_at=START)
    item = dict(record_id=report["report_id"], available_at=later(7), source_ref="04",
                source_sha256=digest(report), nav_cents=19987, fees_cents=13)
    if len(end["fills"]) == 3:
        item.update(nav_cents=19989, fees_cents=11)
    view = dict(run_id="run1", source_run_id="run1", account_id="account1", config_id="config1",
                mode="trial", currency="USD", strategy_id="combined", config=cfg, config_sha256=digest(cfg),
                ledger_id=end["ledger_id"], source_ledger_sha256=end["history_digest"],
                ledger_snapshot_sha256=end["digest"], event_upper_seq=len(source["events"]), report_id=report["report_id"],
                valuation_at_utc=CLOSE, published_at=later(7), source_ref="03+04", scope="nasdaq_common",
                pages={"performance": [item]}, gaps={"performance": list(report["gaps"])})
    return dict(args, report=report, view=view)


def projection(target_id):
    """Independent 03 statement, including the 2+1 partial fill split."""
    records = []
    expected = [("S", A, "SELL", 1, 3), ("S", B, "BUY", 2, 4),
                ("L", B, "BUY", 2, 4), ("S", B, "BUY", 1, 2)]
    for n, (sid, i, side, qty, fee) in enumerate(expected, 1):
        stamp = f"2025-03-10T14:00:0{n + 3}Z"
        split = dict(strategy_id=sid, quantity=qty, fee_cents=fee)
        records.append(dict(event_id=f"e{n+3}", fill_id=f"f{n}", seq=n+3, version=1, status="posted",
                            occurred_at=stamp, available_at=stamp, kind="fill", side=side, allocations=[split],
                            instrument_id=i, quantity=qty, price_cents=1000, fee_cents=fee))
    return dict(account_id="account1", mode="trial", currency="USD", publisher="03", source_ref="allocations",
                version=1, status="reconciled", published_at=later(0), available_at=later(1), read_at=later(2),
                expires_at=later(8), target_id=target_id, snapshot_id="book1", policy_ref="config1",
                events=records, positions={A: 6, B: 5}, cash_cents=8987, fees_cents=13)


def bundle(carry=False, tail="filled", stale=False):
    data = setup(carry, tail, stale)
    data["attribution"] = projection(net_targets(**data["planning"])["target_id"])
    if tail in ("open", "cancel"):
        data["attribution"]["events"].pop()
        data["attribution"].update(positions={A: 6, B: 4}, cash_cents=9989, fees_cents=11)
    return data


def pins_for(args):
    return {k: digest(v) for k, v in args.items()}


def inspect(args, pins=None):
    from domains.acceptance.portfolio import verify_portfolio
    return verify_portfolio(**args, trusted=pins if pins is not None else pins_for(args), now=later(9))


class PortfolioTests(unittest.TestCase):
    def test_partial_is_distinct_from_a_conflict_and_never_grants_execution(self):
        from domains.acceptance.portfolio import audit_portfolio
        data = delivery(bundle())
        pins = pins_for(data)
        full = audit_portfolio(data, trusted=pins, now=later(9))
        self.assertEqual(full["verified"], ["delivery", "portfolio"])
        self.assertFalse(full["execution_eligible"])
        del data["attribution"]
        result = audit_portfolio(data, trusted=pins, now=later(9))
        self.assertEqual((result["status"], result["missing"], result["verified"]),
                         ("partial", ["attribution"], ["delivery"]))
        data["decision"]["status"] = "replaced"
        result = audit_portfolio(data, trusted=pins, now=later(9))
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["verified"], ["delivery"])
        self.assertEqual(result["issues"][0]["stage"], "decision")
        del data["view"]
        result = audit_portfolio(data, trusted=pins_for(data), now=later(9))
        self.assertEqual((result["status"], result["verified"]), ("unverified", []))

    def test_report_referencing_another_risk_preserves_only_amount_readback(self):
        from domains.acceptance.portfolio import audit_portfolio
        data = bundle()
        data["inputs"]["evidence"]["comparison"]["chain"]["risk"]["source_sha256"] = "f" * 64
        data = delivery(data)
        result = audit_portfolio(data, trusted=pins_for(data), now=later(9))
        self.assertEqual(result["verified"], ["delivery"])
        self.assertEqual(result["delivery"]["nav_cents"], 19987)
        self.assertEqual(result["issues"][0]["reason"], "CHAIN_SOURCE_CONFLICT:risk")
        self.assertEqual(result["status"], "failed")
        self.assertNotIn("portfolio", result)
        data["view"]["pages"]["performance"][0]["fees_cents"] += 1
        result = audit_portfolio(data, trusted=pins_for(data), now=later(9))
        self.assertEqual((result["status"], result["verified"]), ("failed", []))

    def test_routes_and_withdrawal_on_recheck(self):
        for route in ("quant", "research", "joint"):
            data = bundle()
            risk = data["risk"]
            for row in risk["orders"]:
                key = row["report_ref"]
                record = risk["reports"][key]
                record.update(route=route)
                if route == "quant":
                    row.update(judgment_id=None, judgment_version=None)
                    record.update(judgment_id=None, judgment_version=None, judgment_ref=None)
                if route != "research":
                    record["score_ref"] = digest(["score", row["instrument_id"], row["strategy_id"]])
                    risk["trusted"]["active_refs"][record["score_ref"]] = END
                risk["trusted"]["reports"][key] = digest(record)
            data["decision"] = assess_plan(**risk)
            chain = data["inputs"]["evidence"]["comparison"]["chain"]
            chain["risk"]["source_sha256"] = digest(data["decision"])
            chain["score"]["source_sha256"] = digest(risk["reports"])
            data = delivery(data)
            out = inspect(data)
            self.assertEqual({x["route"] for x in out["evidence_by_order"].values()}, {route})
            self.assertEqual(len(out["evidence_by_order"]), 3)
            risk["trusted"]["active_refs"].clear()
            with self.subTest(route=route), self.assertRaisesRegex(ValueError, "RISK_DECISION_CONFLICT"):
                inspect(data)

    def test_wrong_opening_ownership_even_if_total_and_nav_are_identical(self):
        data = bundle()
        risk = data["risk"]
        risk["account"]["positions"][0]["qty"] = 3
        risk["account"]["positions"][1]["qty"] = 4
        risk["trusted"]["account"] = digest(risk["account"])
        data["decision"] = assess_plan(**risk)
        self.assertEqual(data["decision"]["decision"], "allow")
        chain = data["inputs"]["evidence"]["comparison"]["chain"]
        chain["risk"]["source_sha256"] = digest(data["decision"])
        with self.assertRaisesRegex(ValueError, "OPENING_OWNERSHIP"):
            inspect(delivery(data))

    def test_preexisting_reservation_is_not_reordered(self):
        result = inspect(delivery(bundle(carry=True)))
        self.assertEqual(result["order_ids"], ["order-S-sec1", "order-S-sec2"])
        self.assertEqual(result["carried_order_ids"], ["order-L-sec2"])
        self.assertEqual((result["positions"], result["fees_cents"]), ({A: 6, B: 5}, 13))

    def test_open_partial_and_confirmed_cancel_are_distinct(self):
        for tail, pending, locked in (("open", {"order-S-sec2": 1}, 1002), ("cancel", {}, 0)):
            with self.subTest(tail=tail):
                result = inspect(delivery(bundle(tail=tail)))
                self.assertEqual(result["positions"], {A: 6, B: 4})
                self.assertEqual((result["fees_cents"], result["nav_cents"]), (11, 19989))
                self.assertEqual(result["open_orders"], pending)
                self.assertEqual(result["frozen_cents"], locked)
                self.assertEqual(result["unsettled_cents"], 997)
                self.assertEqual(result["available_cents"], 9989 - locked - 997)
                self.assertEqual(result["fill_ids"], ["f1", "f2", "f3"])

    def test_retransmission_preserves_financial_totals_but_changes_cut(self):
        result = inspect(delivery(bundle(tail="repeat")))
        self.assertEqual(result["fill_ids"], ["f1", "f2", "f3", "f4"])
        self.assertEqual((result["nav_cents"], result["fees_cents"], result["event_upper_seq"]), (19987, 13, 8))

    def test_stale_at_reservation_despite_initial_allow(self):
        with self.assertRaisesRegex(ValueError, "RESERVATION_RISK:EXPIRED_OR_FUTURE"):
            inspect(delivery(bundle(stale=True)))

    def test_combined_sale_partial_purchases_and_readback(self):
        args = delivery(bundle())
        original = deepcopy(args)
        out = inspect(args)
        self.assertEqual(out["positions"], {A: 6, B: 5})
        self.assertEqual((out["cash_cents"], out["nav_cents"], out["fees_cents"]), (8987, 19987, 13))
        self.assertEqual(out["fill_ids"], ["f1", "f2", "f3", "f4"])
        self.assertEqual(out["order_ids"], ["order-L-sec2", "order-S-sec1", "order-S-sec2"])
        self.assertEqual(out["event_upper_seq"], 7)
        long, short = (out["strategies"][s] for s in ("L", "S"))
        self.assertEqual((long["positions"][A]["actual"], short["positions"][A]["actual"]), (4, 2))
        self.assertEqual((long["positions"][A]["target"], short["positions"][A]["target"]), (6, 0))
        self.assertEqual((long["positions"][B]["actual"], short["positions"][B]["actual"]), (2, 3))
        self.assertEqual((long["cash_cents"], short["cash_cents"]), (3996, 4991))
        self.assertEqual((long["fees_cents"], short["fees_cents"]), (4, 9))
        self.assertEqual(out["business"], "unverified")
        self.assertFalse(out["execution_eligible"])
        self.assertEqual(out["gaps"], args["report"]["gaps"])
        self.assertIn("market:MISSING_BENCHMARK", out["gaps"])
        self.assertEqual(inspect(args), out)
        self.assertEqual(args, original)

    def test_relinked_report_still_has_to_match_original_sources(self):
        for stage in ("risk", "target", "score", "execution"):
            data = bundle()
            data["inputs"]["evidence"]["comparison"]["chain"][stage]["source_sha256"] = "f" * 64
            with self.subTest(stage=stage), self.assertRaisesRegex(ValueError, "CHAIN_SOURCE_CONFLICT:" + stage):
                inspect(delivery(data))

    def test_risk_cannot_be_backdated_to_target_time(self):
        data = bundle()
        data["inputs"]["evidence"]["comparison"]["chain"]["risk"]["available_at"] = DECISION
        with self.assertRaisesRegex(ValueError, "CHAIN_SOURCE_TIME"):
            inspect(delivery(data))

    def test_strategy_cash_reassignment_preserving_total_is_rejected(self):
        data = bundle()
        virtual = data["inputs"]["evidence"]["attribution"]["strategies"]
        for name in ("opening_cash_cents", "closing_cash_cents"):
            virtual[name]["L"] += 1
            virtual[name]["S"] -= 1
        with self.assertRaisesRegex(ValueError, "STRATEGY_TOTAL_CONFLICT"):
            inspect(delivery(data))

    def test_ledger_reallocation_and_duplicate_or_missing_fills(self):
        for change in ("duplicate", "missing", "swap", "fee", "price"):
            data = delivery(bundle())
            events = data["attribution"]["events"]
            if change == "duplicate":
                events.append(events[1])
            elif change == "missing":
                del events[-1]
            elif change == "swap":
                events[1]["allocations"], events[2]["allocations"] = events[2]["allocations"], events[1]["allocations"]
            elif change == "fee":
                events[1]["fee_cents"] += 1
                events[2]["fee_cents"] -= 1
            else:
                events[1]["price_cents"] += 1
                events[2]["price_cents"] -= 1
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "POSTED_FILL_CONFLICT"):
                inspect(data)

    def test_repinning_portal_budget_or_policy_does_not_help(self):
        for change in (dict(budget="200.01"), dict(effective_at=NOW)):
            data = delivery(bundle())
            view = data["view"]
            view["config"].update(change)
            view["config_sha256"] = digest(view["config"])
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "PORTAL_BUDGET|OPENING_TIME"):
                inspect(data)

    def test_missing_or_mutated_independent_receipts_fail_closed(self):
        data = delivery(bundle())
        original = pins_for(data)
        for key in data:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "UNVERIFIED_OR_REVISED"):
                inspect(data, {k: v for k, v in original.items() if k != key})
        data["risk"]["health"]["stop"] = True
        with self.assertRaisesRegex(ValueError, "RISK_DECISION_CONFLICT"):
            inspect(data)


    def test_changed_price_limit_or_qty_after_risk(self):
        for field, replacement, reason in (("fee_cents", 5, "RESERVATION_TERMS"),
                                            ("qty", 1, "NET_ORDER_CONFLICT"),
                                            ("target_id", "other", "ORDER_TARGET_CONFLICT")):
            data = bundle()
            risk = data["risk"]
            row = risk["orders"][-1]
            row[field] = replacement
            ref = row["report_ref"]
            risk["reports"][ref].update(target_id=row["target_id"], max_qty=row["qty"])
            risk["trusted"]["reports"][ref] = digest(risk["reports"][ref])
            data["decision"] = assess_plan(**risk)
            self.assertEqual(data["decision"]["decision"], "allow")
            chain = data["inputs"]["evidence"]["comparison"]["chain"]
            chain["risk"]["source_sha256"] = digest(data["decision"])
            chain["score"]["source_sha256"] = digest(risk["reports"])
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, reason):
                inspect(delivery(data))


def moved(tail="filled", qty=2, cents=1000):
    data = bundle(tail=tail)
    p = data["planning"]
    p["portal"]["transfer_rule_ref"] = "valued-v1"
    p["request"]["inputs_sha256"] = digest([p["portal"], p["account"], p["strategies"]])
    target = net_targets(**p)["target_id"]
    data["attribution"]["target_id"] = target
    data["risk"] = risk_packet(target, False)
    data["decision"] = assess_plan(**data["risk"])
    chain = data["inputs"]["evidence"]["comparison"]["chain"]
    chain["score"]["source_sha256"] = digest(data["risk"]["reports"])
    chain["target"]["source_sha256"] = target
    chain["risk"]["source_sha256"] = digest(data["decision"])
    last = data["inputs"]["audits"][-1]["snapshot"]
    seq = last["event_upper_seq"]
    stamp = "2025-03-10T15:00:00Z"
    values = dict(occurred_at=stamp, from_strategy="S", to_strategy="L", instrument_id=A,
                  price_cents=cents, debit_cents=cents*qty, credit_cents=cents*qty,
                  approval_ref="fixture-grant", valuation_ref="fixture-mark")
    event = dict(values, event_id="x", quantity=qty, kind="transfer", seq=seq + 1, version=1,
                 status="posted", rule_ref="valued-v1", available_at=stamp)
    data["attribution"]["events"].append(event)
    virtual = data["inputs"]["evidence"]["attribution"]["strategies"]
    virtual["transfers"] = [dict(values, after_seq=seq, transfer_id="x", qty=qty)]
    virtual["closing_cash_cents"]["L"] -= qty*cents
    virtual["closing_cash_cents"]["S"] += qty*cents
    virtual["closing_positions"]["L"][A] += qty
    if qty == 2:
        del virtual["closing_positions"]["S"][A]
    else:
        virtual["closing_positions"]["S"][A] -= qty
    meta = dict(run_id="run1", ledger_id=last["ledger_id"], policy_ref="config1", account_id="account1",
                currency="USD", mode="trial", source_version="1", expires_at=CLOSE, withdrawn_at=None)
    at = "2025-03-10T14:56:00Z"
    mark = dict(meta, source_ref="fixture-mark", status="verified", as_of=at, price_basis="raw",
                instrument_id=A, price_cents=cents, published_at=at, available_at=at, read_at=at)
    at = "2025-03-10T14:58:00Z"
    terms = dict(values, event_id="x", quantity=qty, kind="transfer", version=1, rule_ref="valued-v1")
    grant = dict(meta, source_ref="fixture-grant", status="approved", rule_ref="valued-v1",
                 terms_sha256=digest(terms), valuation_sha256=digest(mark), target_id=target,
                 published_at=at, available_at=at, read_at=at)
    data["transfer_proofs"] = {"x": dict(approval=grant, valuation=mark)}
    return delivery(data)


class TransferTests(unittest.TestCase):
    def test_only_virtual_balances_change(self):
        args = moved()
        before = deepcopy(args)
        actual = inspect(args)
        self.assertEqual(before, args)
        baseline = inspect(delivery(bundle()))
        for k in ("nav_cents", "cash_cents", "fees_cents", "fill_ids", "positions", "event_upper_seq"):
            self.assertEqual(actual[k], baseline[k])
        self.assertEqual(actual["transfer_ids"], ["x"])
        for sid, qty, cash in (("L", 6, 1996), ("S", 0, 6991)):
            self.assertEqual(actual["strategies"][sid]["positions"][A]["actual"], qty)
            self.assertEqual(actual["strategies"][sid]["cash_cents"], cash)
        self.assertFalse(actual["execution_eligible"])
        self.assertEqual(actual["business"], "unverified")

    def test_refs_alone_and_unpinned_documents_fail(self):
        from domains.acceptance.portfolio import audit_portfolio
        data = moved()
        pins = pins_for(data)
        del pins["transfer_proofs"]
        audit = audit_portfolio(data, trusted=pins, now=later(9))
        self.assertEqual((audit["status"], audit["missing"], audit["verified"]),
                         ("partial", ["transfer_proofs"], ["delivery"]))
        with self.assertRaisesRegex(ValueError, "TRANSFER_PROOFS_UNVERIFIED"):
            inspect(data, pins)
        del data["transfer_proofs"]
        with self.assertRaisesRegex(ValueError, "TRANSFER_PROOFS_REQUIRED"):
            inspect(data)

    def test_repricing_both_legs_or_changing_qty_needs_new_evidence(self):
        original = moved()["transfer_proofs"]
        for data, reason in ((moved(cents=990), "TRANSFER_VALUATION"), (moved(qty=1), "TRANSFER_APPROVAL")):
            data["transfer_proofs"] = original
            with self.assertRaisesRegex(ValueError, reason):
                inspect(data)

    def test_cut_rule_valuation_and_revocation(self):
        for kind, key, value, reason in [
                ("approval", "rule_ref", "other", "APPROVAL"),
                ("approval", "target_id", "other", "APPROVAL"),
                ("approval", "withdrawn_at", "2025-03-10T15:00:00Z", "PROOF_TIME"),
                ("approval", "status", "pending", "APPROVAL"),
                ("valuation", "ledger_id", "other", "SCOPE"),
                ("valuation", "price_basis", "adjusted", "VALUATION"),
                ("valuation", "instrument_id", B, "VALUATION"),
                ("valuation", "source_version", "", "SCOPE"),
                ("valuation", "read_at", later(0), "PROOF_TIME"),
                ("valuation", "expires_at", "2025-03-10T15:00:00Z", "PROOF_TIME")]:
            data = moved()
            data["transfer_proofs"]["x"][kind][key] = value
            with self.subTest(kind=kind, key=key), self.assertRaisesRegex(ValueError, "TRANSFER_" + reason):
                inspect(data)

    def test_rebuilt_report_does_not_override_virtual_journal(self):
        data = moved()
        data["inputs"]["evidence"]["attribution"]["strategies"]["transfers"][0]["transfer_id"] = "other"
        with self.assertRaisesRegex(ValueError, "TRANSFER_REPORT_CONFLICT"):
            inspect(delivery(data))

    def test_extra_proof_and_open_commitment_are_not_closed(self):
        data = moved()
        data["transfer_proofs"]["other"] = data["transfer_proofs"]["x"]
        with self.assertRaisesRegex(ValueError, "TRANSFER_PROOFS_REQUIRED"):
            inspect(data)
        with self.assertRaisesRegex(ValueError, "TRANSFER_PENDING_REVIEW"):
            inspect(moved(tail="open"))

    def test_transfers_cannot_create_additional_physical_fills(self):
        data = moved()
        data["attribution"]["events"][-1]["seq"] += 1
        with self.assertRaisesRegex(ValueError, "TRANSFER_CUT"):
            inspect(data)
        data = moved()
        data["attribution"]["events"].append(deepcopy(data["attribution"]["events"][-1]))
        with self.assertRaisesRegex(ValueError, "DUPLICATE_OR_REORDERED"):
            inspect(data)


def combined_pages():
    args = moved()
    pages = args["view"]["pages"]
    target = args["attribution"]["target_id"]

    def item(key, **fields):
        return dict(record_id=key, source_ref="fixture", available_at=later(7), **fields)

    pages["performance"][0].update(opening_nav="200", closing_nav="199.87", nav="199.87", fees="0.13")
    pages["overview"] = [item("summary", nav="199.87", cash="89.87", fees="0.13", holdings_count=2, fills_count=4)]
    pages["portfolio"] = [item("target-" + k, target_id=target, instrument_id=k, target_qty=n)
                          for k, n in ((A, "6"), (B, "5"))]
    pages["holdings"] = [item("holding-" + k, instrument_id=k, quantity=n, mark="10.00", event_seq=7,
                              cash="89.87", settled_cash="79.90", frozen_cash="0.00", cost=cost)
                         for k, n, cost in ((A, "6", "60.00"), (B, "5", "50.00"))]
    pages["risk"] = [item("risk", target_id=target, receipt_sha256=digest(args["decision"]), decision="allow")]
    pages["execution"] = []
    for seq, (s, i, side, qty, fee) in enumerate((("S", A, "SELL", 1, "0.03"), ("S", B, "BUY", 2, "0.04"),
                                                  ("L", B, "BUY", 2, "0.04"), ("S", B, "BUY", 1, "0.02")), 4):
        key = f"f{seq-3}"
        pages["execution"].append(item(key, instrument_id=i, order_id=f"order-{s}-{i}", fill_id=key,
                                       target_id=target, side=side, quantity=str(qty), event_seq=seq,
                                       event_at=f"2025-03-10T14:00:0{seq}Z", price="10", fee=fee,
                                       notional=str(10*qty)))
    return args


class DisplayTests(unittest.TestCase):
    def test_independent_account_pages_match(self):
        data = combined_pages()
        result = inspect(data)
        self.assertEqual(result["nav_cents"], 19987)
        self.assertEqual(set(result["page_status"]), set(data["view"]["pages"]))
        self.assertNotIn("gap", result["page_status"].values())
        self.assertTrue(set(result["gaps"]) <= set(result["page_gaps"]["performance"]))

    def test_conflicting_decimal_amount_even_if_cents_right(self):
        for field in ("closing_nav", "opening_nav", "fees", "nav"):
            data = combined_pages()
            data["view"]["pages"]["performance"][0][field] = "0.01"
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "DISPLAY_CONFLICT"):
                inspect(data)

    def test_noncanonical_amount_or_boolean(self):
        for value in ("0.1300", "1.3e-1", "NaN", "0.13 USD", True, " 0.13", "0.13 "):
            data = combined_pages()
            data["view"]["pages"]["performance"][0]["fees"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                inspect(data)

    def test_risk_needs_correct_target_and_receipt(self):
        from domains.acceptance.portfolio import audit_portfolio
        for key, value in (("target_id", "wrong"), ("decision", "block"), ("receipt_sha256", "0"*64)):
            data = combined_pages()
            data["view"]["pages"]["risk"][0][key] = value
            result = audit_portfolio(data, trusted=pins_for(data), now=later(9))
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["verified"], ["delivery"])
            self.assertEqual(result["issues"][0]["reason"], "DISPLAY_RISK")

    def test_holding_target_and_cash_must_agree_with_ledger(self):
        for page, field, value in (("overview", "cash", "0.00"), ("holdings", "quantity", "7"),
                                   ("holdings", "mark", "9.9"), ("holdings", "event_seq", 6),
                                   ("portfolio", "target_qty", 7), ("portfolio", "target_id", "wrong"),
                                   ("overview", "fills_count", 5), ("holdings", "settled_cash", "89.87")):
            data = combined_pages()
            data["view"]["pages"][page][0][field] = value
            with self.subTest(page=page, field=field), self.assertRaisesRegex(ValueError, "DISPLAY_|HOLDING_CUT"):
                inspect(data)

    def test_misallocated_or_repeated_fills(self):
        for key, value in (("quantity", 9), ("fee", "0.04"), ("notional", "9"), ("side", "BUY"),
                           ("order_id", "other"), ("target_id", "wrong"), ("fill_id", "f2")):
            data = combined_pages()
            data["view"]["pages"]["execution"][0][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "DISPLAY_|FILL_CUT|PAGE_COVERAGE"):
                inspect(data)

    def test_other_report_cannot_hide_in_unfiltered_list(self):
        data = combined_pages()
        records = data["view"]["pages"]["performance"]
        records.append(dict(records[0], record_id="different"))
        with self.assertRaisesRegex(ValueError, "MIXED_REPORTS"):
            inspect(data)

    def test_missing_page_and_documented_partial_are_preserved(self):
        data = combined_pages()
        data["view"]["pages"]["holdings"].pop()
        with self.assertRaisesRegex(ValueError, "PAGE_COVERAGE:holdings"):
            inspect(data)
        data["view"]["gaps"]["holdings"] = ["incomplete"]
        del data["view"]["pages"]["execution"]
        result = inspect(data)
        self.assertEqual(result["page_status"]["holdings"], "partial")
        self.assertEqual(result["page_status"]["execution"], "gap")
        self.assertIn("incomplete", result["page_gaps"]["holdings"])
        self.assertEqual(result["business"], "unverified")
