"""Friday → Monday. Invented inputs and read-only replay of a fixed reservation."""
from copy import deepcopy
import json
import sqlite3
import unittest

import test_acceptance_net_sources as net
import test_acceptance_portfolio as pf
import test_quant_factors as fc
import test_quant_integration as qa
import test_quant_ranking as ranks
from domains.control.contracts import digest
from domains.quant import service, factors, targets
from test_acceptance_portfolio import A, B, START, DECISION, OPEN, END, later

PRIOR = "2025-03-07T12:00:00Z"
CUT = "2025-03-07T13:00:00Z"
AUCTION = "2025-03-07T09:30:00-05:00"
CHECK = "2025-03-07T15:00:00Z"
RESERVE = "2025-03-07T15:00:01Z"
KEY = "order-L-sec2"
DATES = [(START, PRIOR), (DECISION, CUT), (OPEN, AUCTION), (pf.NOW, CHECK),
         ("2025-03-10T13:59:50Z", "2025-03-07T14:59:50Z"),
         ("2025-03-10T16:00:00-04:00", "2025-03-07T16:00:00-05:00"),
         ('"2025-03-10"', '"2025-03-07"'), ('"run1"', '"prior-run"')]


def earlier(data):
    text = json.dumps(data)
    for old, new in DATES:
        text = text.replace(old, new)
    return json.loads(text)


def original_scores():
    def march(x):
        return json.loads(json.dumps(x).replace("2025-01-", "2025-03-"))
    stamp = march(fc.t(6))
    pool = factors.historical_pool(march(fc.scope((A, B))), [march(fc.listing(s)) for s in (A, B)], as_of=stamp)
    calendar = march(fc.calendar(6))
    calendar["sessions"][0] = "2025-03-05"
    obs = march([fc.price(A, 103), fc.price(B, 101)])
    for row in obs:
        row["data"]["dates"] = calendar["sessions"]
    batch = factors.compute_factor(factors.freeze_factor(fc.definition()), pool, obs, calendar=calendar,
        cleaning=fc.CLEAN, batch_id="prior-score", code_version="test", valid_until=END)["batch"]
    return dict(batch=batch, expected_sha256=batch["sha256"], period_id="p1",
                published_at=stamp, received_at=stamp, excluded_symbols={})


def original_targets(db):
    raw = original_scores()
    scores = factors.score_manifest(**raw)
    planning = earlier(pf.targets(False))
    qa.bind_members(db, planning)
    sources = {}
    for row in planning["strategies"]:
        sid = row["strategy_id"]
        p = earlier(net.proposal(sid, scores, False))
        if sid == "L":
            p["policy"]["budget_cents"] = 6000
            p["quotes"]["rows"][1]["natr14"] = "2"
        for name in ("policy", "quotes", "snapshot"):
            p["expected"][name + "_sha256"] = digest(p[name])
        packet = service.propose(**qa.rerank(p))["packet"]
        req = packet["request"]
        live = {k: req[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
        live.update(as_of=CUT, prices={A: "10.00", B: "10.00"},
                    active_refs=[x["score_ref"] for x in req["legs"] if x["score_ref"]])
        receipt = targets.receive(db, packet, expected=req, current=live, at=CUT)
        sources[sid] = dict(proposal=p, receipt=receipt, references={})
        row.update(source_ref=packet["sha256"], published_at=CUT, available_at=CUT, read_at=CUT)
        row["positions"] = {q["instrument_id"]: dict(actual=q["old_qty"], target=q["target_qty"],
                                                     reason=leg["reason"])
                            for leg, q in zip(req["legs"], packet["quantities"], strict=True)}
    planning["request"]["inputs_sha256"] = digest([planning["portal"], planning["account"], planning["strategies"]])
    plan, origin = net.archive_net(db, planning, sources)
    return plan, dict(planning=planning, sources=sources, origin=origin,
                      batches={"prior-score": dict(manifest=raw, withdrawn_at=None)})


def prior_cycle(db):
    plan, cycle = original_targets(db)
    risk = earlier(pf.risk_packet(plan["target_id"], False))
    order, = [o for o in risk["orders"] if o["order_id"] == KEY]
    risk["orders"] = [order]
    ref = order["report_ref"]
    report = risk["reports"][ref]
    risk["reports"] = {ref: report}
    legs = service.propose(**cycle["sources"]["L"]["proposal"])["packet"]["request"]["legs"]
    score, = [leg["score_ref"] for leg in legs if leg["instrument_id"] == B]
    order.update(judgment_id=None, judgment_version=None)
    report.update(judgment_id=None, judgment_version=None, route="quant", judgment_ref=None, score_ref=score)
    risk["trusted"].update(active_refs={score: END}, reports={ref: digest(report)},
        quotes={k: digest(v) for k, v in risk["quotes"].items()}, health=digest(risk["health"]),
        policies={p["strategy_id"]: digest(p) for p in risk["policies"]},
        calendar=digest(risk["calendar"]), account=digest(risk["account"]))
    decision = pf.assess_plan(**risk)
    assert decision["decision"] == "allow", decision
    return dict(cycle, risk=risk, decision=decision)



def split_carry(args, tail):
    events = args["inputs"]["events"]
    events[5]["payload"].update(qty=1, fee_cents=2)
    if tail == "old-cancel":
        at = "2025-03-10T14:00:08Z"
        events.append(dict(pf.proof("book-8", at), seq=8, revision=1, event_id="e8", kind="cancel",
                           occurred_at=at, payload=dict(order_id=KEY, status="confirmed")))
    args["attribution"].update(positions={A: 6, B: 4}, cash_cents=9989, fees_cents=11)
    fill = args["attribution"]["events"][2]
    fill.update(quantity=1, fee_cents=2)
    fill["allocations"][0].update(quantity=1, fee_cents=2)
    virtual = args["inputs"]["evidence"]["attribution"]["strategies"]
    virtual["closing_cash_cents"]["L"] = 4998
    virtual["closing_positions"]["L"][B] = 1


def split_view(pages, count, frozen):
    pages["performance"][0].update(nav_cents=19989, fees_cents=11)
    pages["overview"][0].update(nav="199.89", cash="99.89", fees="0.11")
    for pos in pages["holdings"]:
        pos.update(cash="99.89", settled_cash="89.92", frozen_cash="10.02" if frozen else "0.00",
                   event_seq=count)
        if pos["instrument_id"] == B:
            pos.update(quantity="4", cost="40.00")


def refresh(data, tail):
    args = data["portfolio"]
    i = args["inputs"]
    a, e = i["opening"], i["events"]
    a.update(as_of=PRIOR, published_at=PRIOR, available_at=PRIOR, read_at=PRIOR)
    e[0].update(occurred_at=RESERVE, published_at=RESERVE, available_at=RESERVE, read_at=RESERVE)
    first = pf.statement(a, e[:1], START, {A: 7}, 13000, 20000, 0, {}, 0, 2004, {KEY: 2})
    end = i["audits"][-1]["snapshot"]
    fills = {k: {f: r[f] for f in ("order_id", "instrument_id", "side", "price_cents", "qty", "fee_cents")}
             for k, r in end["fills"].items()}
    old = tail in ("old-open", "old-cancel")
    if old:
        split_carry(args, tail)
        fills["f3"].update(qty=1, fee_cents=2)
    partial = len(fills) == 3 or old
    frozen = 1002 if tail == "old-open" else end["frozen_cents"]
    last = pf.statement(a, e, pf.CLOSE, {A: 6, B: 4 if partial else 5}, 9989 if partial else 8987,
                        19989 if partial else 19987, 11 if partial else 13, fills, 997, frozen,
                        {KEY if old else "order-S-sec2": 1} if frozen else {})
    i["manifest"]["event_upper_seq"] = i["manifest"]["cuts"][-1]["event_upper_seq"] = len(e)
    i["audits"] = [first, last]
    for cut, audit in zip(i["manifest"]["cuts"], i["audits"], strict=True):
        cut["audit_digest"] = audit["digest"]
    trusted = i["trusted"]
    trusted["manifest"] = digest(i["manifest"])
    series = pf.value_account(opening=a, events=e, audits=i["audits"], manifest=i["manifest"],
                              trusted=trusted, as_of=later(2))
    trusted["series"] = digest(series)
    ev = i["evidence"]
    ev["comparison"]["chain"]["execution"]["source_sha256"] = last["snapshot"]["history_digest"]
    for node in [ev["comparison"], ev["report"], ev["attribution"]["strategies"],
                 *ev["comparison"]["chain"].values()]:
        node.update(account_digest=series["digest"], event_upper_seq=len(e))
    net.link(data)
    if old:
        split_view(data["portfolio"]["view"]["pages"], len(e), frozen)
    return data


def history(db, tail="filled"):
    current = net.fixture(db, True, "filled" if tail.startswith("old-") else tail)
    prior = prior_cycle(db)
    active = current["portfolio"]["risk"]
    active["policies"] = deepcopy(prior["risk"]["policies"])
    active["trusted"]["policies"] = deepcopy(prior["risk"]["trusted"]["policies"])
    return refresh(current, tail), prior


def archived(db, tail="filled"):
    current, cycle = history(db, tail)
    portfolio = current["portfolio"]
    i = portfolio["inputs"]
    event = i["events"][0]
    order, = cycle["risk"]["orders"]
    authority = dict(pf.proof("prior-statement", PRIOR), as_of=PRIOR, cash_cents=13000,
                     positions={A: 7}, nav_cents=20000, fees_cents=0, fills={},
                     frozen_cents=0, unsettled_cents=0, open_orders={})
    marks = [dict(pf.proof("prior-mark", PRIOR), as_of=PRIOR, price_cents=1000,
                  price_basis="raw", instrument_id=A)]
    cycle.update(config=dict(portfolio["view"]["config"], effective_at=PRIOR), authority=authority, marks=marks,
        links={KEY: dict(ledger_id=i["manifest"]["ledger_id"], event_id=event["event_id"],
                         reserve_sha256=digest(event), order_sha256=digest(order),
                         decision_sha256=digest(cycle["decision"]))})
    status = dict(order_sha256=digest(order), checked_through=pf.CLOSE, withdrawn_at=None)
    portfolio["view"]["pages"]["execution"] = net.execution_rows(
        i, portfolio["risk"], portfolio["decision"], prior={"prior-run": cycle})
    return dict(current=current, prior={"prior-run": cycle}, statuses={KEY: status})


def pins(data):
    return dict(current=net.pins(data["current"]),
                prior={k: digest(v) for k, v in data["prior"].items()}, statuses=digest(data["statuses"]))


def read(db, data, trusted=None):
    from domains.acceptance.carry import verify_history
    return verify_history(db, **data, trusted=trusted or pins(data), host={}, now=later(9))


def rebind(data):
    """Reissue risk evidence after changing a fixture, never alter the ledger."""
    cycle = data["prior"]["prior-run"]
    risk = cycle["risk"]
    risk["trusted"]["reports"] = {k: digest(v) for k, v in risk["reports"].items()}
    decision = cycle["decision"] = pf.assess_plan(**risk)
    assert decision["decision"] == "allow", decision["reason"]
    cycle["links"][KEY].update(decision_sha256=digest(decision), order_sha256=digest(risk["orders"][0]))
    data["statuses"][KEY]["order_sha256"] = digest(risk["orders"][0])


class CarryTests(unittest.TestCase):
    def sample(self, tail="filled"):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        data = archived(db, tail)
        return db, data, data["prior"]["prior-run"]

    def test_previous_approval_and_today_have_disjoint_orders(self):
        db, data, old = self.sample()
        db.execute("PRAGMA query_only=ON")
        before = db.total_changes
        result = read(db, data)
        self.assertEqual(result, read(db, data))
        self.assertEqual(before, db.total_changes)
        self.assertEqual(result["history_status"], "matched_records")
        self.assertEqual(result["missing_prior_admissions"], [])
        self.assertNotIn(KEY, result["current_orders"])
        self.assertEqual(result["prior_orders"][KEY]["run_id"], "prior-run")
        self.assertEqual(result["prior_orders"][KEY]["link"]["decision_sha256"], digest(old["decision"]))
        self.assertNotEqual(result["prior_orders"][KEY]["target_id"], result["delivery"]["target_id"])
        self.assertEqual(result["delivery"]["cash_cents"], 8987)
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(result["business"], "unverified")

    def test_partial_and_cancel_release_only_remaining_reservation(self):
        for tail, frozen in (("old-open", 1002), ("old-cancel", 0)):
            with self.subTest(tail=tail):
                db, data, old = self.sample(tail)
                r = read(db, data)
                self.assertEqual(r["carried_orders"][KEY]["reserved_cents"], 2004)
                self.assertEqual(r["delivery"]["cash_cents"], 9989)
                self.assertEqual(r["delivery"]["nav_cents"], 19989)
                self.assertEqual(r["delivery"]["positions"], {A: 6, B: 4})
                self.assertEqual(r["delivery"]["open_orders"], {KEY: 1} if frozen else {})
                self.assertEqual(r["delivery"]["available_cents"], 8992 - frozen)
                self.assertEqual(r["delivery"]["frozen_cents"], frozen)
                self.assertEqual(r["open_for_review"], [KEY] if frozen else [])

    def test_missing_archive_preserves_partial_evidence(self):
        db, data, old = self.sample()
        data.update(prior={}, statuses={})
        result = read(db, data)
        self.assertEqual(result["missing_prior_admissions"], [KEY])
        self.assertEqual(result["history_status"], "partial")
        self.assertEqual(result["delivery"]["nav_cents"], 19987)
        self.assertEqual(result["carried_orders"][KEY]["original_admission"], "unverified")

    def test_removing_expected_cycle_is_not_a_partial_result(self):
        db, data, old = self.sample()
        trusted = pins(data)
        data["prior"].clear()
        with self.assertRaisesRegex(ValueError, "PRIOR_INDEX"):
            read(db, data, trusted)

    def test_new_decision_cannot_cover_old_reservation(self):
        db, data, old = self.sample()
        old["links"][KEY]["decision_sha256"] = digest(data["current"]["portfolio"]["decision"])
        with self.assertRaisesRegex(ValueError, "PRIOR_BINDING"):
            read(db, data)

    def test_old_cycle_cannot_be_copied_to_another_account(self):
        db, data, old = self.sample()
        old["config"]["account_id"] = "elsewhere"
        with self.assertRaisesRegex(ValueError, "PRIOR_CONFIG"):
            read(db, data)

    def test_original_statement_disagrees_despite_balanced_current_ledger(self):
        db, data, old = self.sample()
        old["authority"]["cash_cents"] += 1
        with self.assertRaisesRegex(ValueError, "PRIOR_STATEMENT_CONFLICT"):
            read(db, data)

    def test_reissued_order_with_changed_fee_cannot_reuse_reservation(self):
        db, data, old = self.sample()
        old["risk"]["orders"][0]["fee_cents"] += 1
        rebind(data)
        with self.assertRaisesRegex(ValueError, "PRIOR_RESERVATION_TERMS"):
            read(db, data)

    def test_signed_risk_recheck_against_modification_before_reserve(self):
        db, data, old = self.sample()
        risk = old["risk"]
        risk["quotes"][B]["volume_qty"] += 1
        risk["trusted"]["quotes"][B] = digest(risk["quotes"][B])
        with self.assertRaisesRegex(ValueError, "DECISION_BINDING_CHANGED"):
            read(db, data)

    def test_original_risk_expires_before_reservation(self):
        db, data, old = self.sample()
        risk = old["risk"]
        risk["quotes"][B]["valid_until"] = RESERVE
        risk["trusted"]["quotes"][B] = digest(risk["quotes"][B])
        rebind(data)
        with self.assertRaisesRegex(ValueError, "EXPIRED_OR_FUTURE"):
            read(db, data)

    def test_prior_order_deadline_must_equal_pending_deadline(self):
        db, data, old = self.sample()
        old["risk"]["orders"][0]["valid_until"] = "2025-03-10T19:00:00Z"
        rebind(data)
        with self.assertRaisesRegex(ValueError, "CARRY_WINDOW"):
            read(db, data)

    def test_approval_reference_expires_before_monday_fill(self):
        db, data, old = self.sample()
        refs = old["risk"]["trusted"]["active_refs"]
        refs[next(iter(refs))] = "2025-03-10T14:00:06Z"
        rebind(data)
        with self.assertRaisesRegex(ValueError, "CARRY_EVIDENCE_EXPIRED"):
            read(db, data)

    def test_old_score_withdrawn_after_friday_risk_check(self):
        db, data, old = self.sample()
        old["batches"]["prior-score"]["withdrawn_at"] = START
        with self.assertRaisesRegex(ValueError, "SCORE_WITHDRAWN_OR_EXPIRED"):
            read(db, data)

    def test_actual_old_fill_is_exclusive_withdrawal_boundary(self):
        db, data, _ = self.sample()
        status = data["statuses"][KEY]
        for stamp in ("2025-03-10T14:00:05.999999Z", "2025-03-10T10:00:06-04:00"):
            status["withdrawn_at"] = stamp
            with self.assertRaisesRegex(ValueError, "CARRY_WITHDRAWN"):
                read(db, data)
        status["withdrawn_at"] = "2025-03-10T14:00:06.000001Z"
        self.assertEqual(read(db, data)["history_status"], "matched_records")

    def test_remaining_order_needs_status_after_last_fill(self):
        db, data, _ = self.sample("old-open")
        status = data["statuses"][KEY]
        status["checked_through"] = "2025-03-10T14:00:08Z"
        with self.assertRaisesRegex(ValueError, "CARRY_STATUS_SCOPE"):
            read(db, data)
        status.update(checked_through=pf.CLOSE, withdrawn_at=pf.CLOSE)
        with self.assertRaisesRegex(ValueError, "CARRY_WITHDRAWN"):
            read(db, data)

    def test_status_clock_outside_scope(self):
        db, data, _ = self.sample()
        data["statuses"][KEY]["withdrawn_at"] = later(1)
        with self.assertRaisesRegex(ValueError, "CARRY_STATUS_CLOCK"):
            read(db, data)
        data["statuses"][KEY].update(checked_through=later(10), withdrawn_at=None)
        with self.assertRaisesRegex(ValueError, "CARRY_STATUS_SCOPE"):
            read(db, data)

    def test_pinned_status_substitution(self):
        db, data, _ = self.sample()
        trusted = pins(data)
        data["statuses"][KEY]["checked_through"] = later(0)
        with self.assertRaisesRegex(ValueError, "STATUSES_UNVERIFIED_OR_REVISED"):
            read(db, data, trusted)

    def test_cannot_reuse_another_orders_status(self):
        db, data, _ = self.sample()
        data["statuses"][KEY]["order_sha256"] = digest(data["current"]["portfolio"]["risk"]["orders"][0])
        with self.assertRaisesRegex(ValueError, "CARRY_STATUS_SCOPE"):
            read(db, data)

    def test_missing_order_status(self):
        db, data, _ = self.sample()
        data["statuses"].clear()
        with self.assertRaisesRegex(ValueError, "CARRY_STATUS_REQUIRED"):
            read(db, data)

    def test_no_superseded_policy(self):
        db, data, old = self.sample()
        risk = old["risk"]
        risk["policies"][0]["confirmation_ref"] = "different-policy"
        risk["trusted"]["policies"]["L"] = digest(risk["policies"][0])
        rebind(data)
        with self.assertRaisesRegex(ValueError, "CARRY_POLICY_CHANGED"):
            read(db, data)

    def test_missing_old_receipt_cannot_be_recreated(self):
        db, data, old = self.sample()
        db.execute("UPDATE main.quant_net_origins SET origin_sha256=? WHERE request_id='prior-run'",
                   (digest("other grant"),))
        before = db.total_changes
        with self.assertRaisesRegex(ValueError, "NET_ORIGIN_CONFLICT"):
            read(db, data)
        self.assertEqual(db.total_changes, before)
        db, data, old = self.sample()
        db.execute("DELETE FROM quant_net_reviews WHERE request_id='prior-run'")
        before = db.total_changes
        with self.assertRaisesRegex(ValueError, "NO_NET_RECEIPT"):
            read(db, data)
        self.assertEqual(before, db.total_changes)

    def test_original_and_current_no_pending(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        args = dict(current=net.fixture(db), prior={}, statuses={})
        r = read(db, args)
        self.assertEqual(r["prior_orders"], {})
        self.assertEqual(len(r["current_orders"]), 3)
        self.assertEqual(r["delivery"]["cash_cents"], 8987)
