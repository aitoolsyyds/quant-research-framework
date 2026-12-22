"""Isolated two-strategy account with a real local 01/02 receipt journal and fixture-only evidence."""
import json
import sqlite3
import unittest
from contextlib import ExitStack
from unittest.mock import patch

from test_acceptance_display_sources import render
import test_acceptance_account as acct
import test_acceptance_carry as carry
import test_acceptance_net_sources as net
import test_acceptance_portfolio as pf
import test_execution_admission as admission
import test_investment_judgment as cards
import test_investment_policy as cfg
import test_quant_netting as netting
from domains.control.contracts import digest
from domains.investment import policy, judgment, service as investment
from domains.portal import account
from domains.quant import factors, service, targets
from test_acceptance_portfolio import A, B, START, DECISION, END, later

MODE = "actual_planning"  # Scope field for the read-only host. All inputs are fictional.
TERMS_END = "2025-03-11T20:00:00Z"


def policy_fixture(db):
    f = cfg.InvestmentPolicyTests()
    f.db, f.receipts = db, {}
    f.portfolio("pL", strategy_id="L", account_alias="account1")
    for symbol in (A, B):
        policy.save_goal(db, "pL", symbol, "value", 1, recorded_at=cfg.T0,
            lookback="12 months", valid_until=TERMS_END, review_at=TERMS_END,
            review_condition="cash needs change", liquidity_needed_at=TERMS_END,
            fund_use="long term", budget="100.00", currency="USD", risk_preference="preserve liquidity",
            payoff_horizon="6 months", review_interval="monthly")
    limits = dict(cfg.LIMITS, max_positions=5, max_position_pct="100", max_gross_exposure_pct="100",
                  max_drawdown_pct="15")
    draft = policy.save_draft(db, "pL", 1, recorded_at=cfg.T1, source_ref="isolated-form",
        goals=[(s, "value", 1) for s in (A, B)], scope="nasdaq_common_stock", benchmark="market",
        currency="USD", budget="100.00", cash_requirement="0.00", risk_preference="preserve liquidity",
        soft_preferences=["lower turnover"], account_limits=limits, strategy_limits=limits)
    f.decision(draft, portfolio_id="pL")
    return draft["sha256"]


def research(db):
    version = policy_fixture(db)
    docs, terms, refs = {}, {}, {}
    host = dict(resolve=docs.get, review_terms=lambda name, rev, at: terms.get((name, rev)))
    for symbol in (A, B):
        raw = json.dumps(cards.example()).replace("2026-03-06", "2025-03-10").replace("-05:00", "-04:00")
        req, sources, _, rule = json.loads(raw.replace("T09:", "T08:").replace("2025Q4", "2024Q4"))
        key = "card-" + symbol
        req["judgment_id"] = key
        req["claim"]["instrument_id"] = symbol
        req["hypothesis"]["id"] = "review-" + symbol
        rule["portfolio_id"] = "pL"
        for item in (req, rule):
            item.update(account_id="account1", instrument_id=symbol, strategy_id="L",
                        policy_version=version, valid_until=TERMS_END)
        for side, bridge in (("support", "reported"), ("against", "one_off")):
            ref, = req["claim"][side]
            name = symbol + "-" + ref["id"]
            docs[name] = dict(sources[ref["id"]], instrument_id=symbol, id=name)
            ref.update(id=name, sha256=cards.pin(docs[name]))
            req["claim"]["profit_bridge"][bridge] = name
        terms[key, 1] = rule
        item = investment.research_decision(db, "pL", req, version=1, **host,
            published_at="2025-03-10T12:35:00Z", received_at="2025-03-10T12:36:00Z",
            effective_at="2025-03-10T12:35:00Z")
        assert item["card"]["decision"] == "candidate", item["card"]["gaps"]
        refs[key] = "in-" + symbol
        sent = investment.transfer(db, "pL", key, run_id="run1", transfer_id="out-" + symbol,
            receipt_id=refs[key], at="2025-03-10T12:40:00Z", read_at="2025-03-10T12:41:00Z", **host)
        assert sent["eligible"] and not sent["execution_eligible"], sent
    return refs, host


def strategy(db, sid, scores, refs, host):
    p = net.proposal(sid, scores, False)
    plan = p["inputs"]["plan"]
    for item in (p["snapshot"], p["expected"], plan):
        item["mode"] = MODE
    if refs:
        plan["route"] = "joint"
        p["inputs"]["research"] = service.research_snapshot(db, portfolio_id=plan["portfolio_id"],
            references=refs, as_of=DECISION, read_at=DECISION, source_ref="isolated-research", **host)
    for key in ("snapshot", "policy", "quotes"):
        p["expected"][key + "_sha256"] = digest(p[key])
    net.qa.rerank(p)
    packet = service.propose(**p)["packet"]
    req = packet["request"]
    current = {k: req[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
    active = [leg[k] for leg in req["legs"] for k in ("score_ref", "judgment_ref") if leg[k]]
    current.update(as_of=DECISION, prices={A: "10.00", B: "10.00"}, active_refs=active)
    receipt = targets.receive(db, packet, expected=req, current=current, at=DECISION)
    return dict(proposal=p, references=refs, receipt=receipt), packet


def books(tail):
    # Configure only test factories. The underlying applications and evidence checks are unchanged.
    with ExitStack() as stack:
        for module in (admission, netting, pf):
            stack.enter_context(patch.dict(module.SCOPE, mode=MODE))
        bundle = pf.bundle(tail=tail)
    bundle["attribution"]["mode"] = MODE
    return bundle


def inputs(db, tail="filled"):
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    investment.install(db)
    service.install(db)
    refs, host = research(db)
    raw = net.score_source()
    scores = factors.score_manifest(**raw)
    p = books(tail)
    planning, risk = p["planning"], p["risk"]
    net.qa.bind_members(db, planning)
    planning["account"]["version"] = risk["account"]["version"]
    sources, legs = {}, {}
    for member in planning["strategies"]:
        sid = member["strategy_id"]
        sources[sid], packet = strategy(db, sid, scores, refs if sid == "L" else {}, host)
        member.update(source_ref=packet["sha256"], published_at=DECISION, available_at=DECISION, read_at=DECISION)
        for leg in packet["request"]["legs"]:
            symbol = leg["instrument_id"]
            member["positions"][symbol]["reason"] = leg["reason"]
            legs[sid, symbol] = leg
    req = planning["request"]
    req["inputs_sha256"] = digest([planning["portal"], planning["account"], planning["strategies"]])
    _, origin = net.archive_net(db, planning, sources)
    target = pf.net_targets(**planning)["target_id"]
    p["attribution"]["target_id"] = target
    for row in risk["policies"]:
        if row["strategy_id"] == "S":
            row["strategy_limits"] = dict(row["strategy_limits"], max_positions=4, max_drawdown_bps=1255)
            risk["trusted"]["policies"]["S"] = digest(row)
    risk["trusted"]["active_refs"] = {}
    for order in risk["orders"]:
        sid, symbol = order["strategy_id"], order["instrument_id"]
        leg = legs[sid, symbol]
        key = order["report_ref"]
        values = dict(target_id=target, judgment_id="card-" + symbol if sid == "L" else None,
                      judgment_version=1 if sid == "L" else None)
        order.update(values)
        report = risk["reports"][key]
        report.update(values, route=sources[sid]["proposal"]["inputs"]["plan"]["route"],
                      score_ref=leg["score_ref"], judgment_ref=leg["judgment_ref"])
        for ref in (leg["score_ref"], leg["judgment_ref"]):
            if ref:
                risk["trusted"]["active_refs"][ref] = END
        risk["trusted"]["reports"][key] = digest(report)
    p["decision"] = pf.assess_plan(**risk)
    assert p["decision"]["decision"] == "allow", p["decision"]["reason"]
    data = p["inputs"]
    chain = data["evidence"]["comparison"]["chain"]
    chain["score"]["source_sha256"] = digest(risk["reports"])
    chain["target"]["source_sha256"] = target
    chain["risk"]["source_sha256"] = digest(p["decision"])
    data["trusted"]["evidence"] = digest(data["evidence"])
    p["report"] = pf.review_account(**data)
    current = dict(portfolio=p, sources=sources, origin=origin, batches={"b1": dict(manifest=raw, withdrawn_at=None)})
    inputs = dict(current=current, prior={}, statuses={})
    config = dict(account_id="account1", config_id="config1", strategy_id="combined", mode=MODE,
                  currency="USD", status="effective", budget="200.00", effective_at=START,
                  risk_preference="preserve liquidity", max_positions=5, max_order_qty="100",
                  max_position_pct="100", max_gross_exposure_pct="100", max_drawdown_pct="15",
                  limit_action="block_new", drawdown_action="pause_and_review")
    net_sha = db.execute("SELECT output_sha256 FROM quant_net_reviews WHERE request_id='run1'").fetchone()[0]
    trusted = dict(carry.pins(inputs), config=digest(config), net=net_sha)
    return dict(**inputs, config=config, trusted=trusted, now=later(9), host=host)


def review(db, args):
    value = account.build_snapshot(db, **args, published_at=later(7))
    saved = json.loads(json.dumps(value, sort_keys=True))
    return saved, account.verify_snapshot(db, **args, snapshot=saved, expected_sha256=digest(value))


def pinned_again(args, changes):
    # A consistent display digest alone cannot override the historical policy.
    config = args["config"] | changes
    return dict(args, config=config, trusted=dict(args["trusted"], config=digest(config)))


def verify_independent(db, args, snap):
    current = args["current"]
    updated = dict(current, portfolio=dict(current["portfolio"], view=snap))
    from domains.acceptance.net_sources import verify_net_sources
    return verify_net_sources(db, **updated, trusted=net.pins(updated), now=args["now"], host=args["host"])


def replace_risk(args, level, **changes):
    """Prepare a fully re-signed fixture, including the changed 03 decision and 04 report."""
    p = args["current"]["portfolio"]
    risk, data = p["risk"], p["inputs"]
    for policy_row in risk["policies"]:
        if level == "strategy_limits" and policy_row["strategy_id"] != "L":
            continue
        policy_row[level].update(changes)
        risk["trusted"]["policies"][policy_row["strategy_id"]] = digest(policy_row)
    p["decision"] = pf.assess_plan(**risk)
    assert p["decision"]["decision"] == "allow", p["decision"]["reason"]
    data["evidence"]["comparison"]["chain"]["risk"]["source_sha256"] = digest(p["decision"])
    data["trusted"]["evidence"] = digest(data["evidence"])
    p["report"] = pf.review_account(**data)
    args["trusted"]["current"]["portfolio"] = pf.pins_for(p)


class MixedAccount(unittest.TestCase):
    def prepare(self, tail="filled", *, writable=False):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.args = inputs(self.db, tail)
        if not writable:
            self.db.execute("PRAGMA query_only=ON")

    def test_both_sources_one_ledger_all_four_closes(self):
        for tail, fills, fees, available, frozen, qty in [
                ("filled", 4, 13, 7990, 0, 5), ("open", 3, 11, 7990, 1002, 4),
                ("cancel", 3, 11, 8992, 0, 4), ("repeat", 4, 13, 7990, 0, 5)]:
            with self.subTest(tail=tail):
                self.prepare(tail)
                before = self.db.total_changes
                snap, proof = review(self.db, self.args)
                self.assertEqual((proof["status"], proof["business"], proof["execution_eligible"]),
                                 ("matched_records", "unverified", False))
                checked = verify_independent(self.db, self.args, snap)
                self.assertEqual([checked["strategies"][s]["route"] for s in ("L", "S")], ["joint", "quant"])
                self.assertEqual(checked["strategies"]["S"]["research_receipts"], {})
                self.assertEqual(len(checked["strategies"]["L"]["research_receipts"]), 2)
                audit = checked["delivery"]
                self.assertEqual((len(audit["order_ids"]), len(audit["fill_ids"]), audit["fees_cents"],
                                  audit["available_cents"], audit["frozen_cents"]), (3, fills, fees, available, frozen))
                self.assertEqual({i["instrument_id"]: i["quantity"] for i in snap["pages"]["holdings"]},
                                 {A: "6", B: str(qty)})
                self.assertEqual(len(snap["pages"]["execution"]), fills)
                self.assertEqual(self.db.total_changes, before)

    def test_same_security_two_strategies_only_one_judgment(self):
        self.prepare()
        snap, _ = review(self.db, self.args)
        trace = verify_independent(self.db, self.args, snap)
        model = acct.query(snap)
        card, = model.query("research", filters={"instrument_id": B})["items"]
        opportunity, = model.export("opportunities", record_id=card["record_id"])["items"]
        order = trace["current_orders"]["order-L-sec2"]
        self.assertEqual(card["source_sha256"], order["judgment_ref"])
        self.assertEqual(card["receipt_sha256"], trace["strategies"]["L"]["research_receipts"]["card-sec2"])
        self.assertEqual(opportunity["score_sha256"], order["score_ref"])
        self.assertEqual(opportunity["target_id"], order["packet_sha256"])
        self.assertNotEqual(opportunity["target_id"], order["target_id"])
        self.assertIsNone(trace["current_orders"]["order-S-sec2"]["judgment_ref"])
        self.assertEqual(model.query("research", filters={"origin_strategy_id": "S"})["items"], [])
        self.assertEqual(card["counter_evidence"], ["sec2-gain"])
        self.assertEqual(len(model.export("execution", filters={"instrument_id": B})["items"]), 3)

    def test_complete_account_and_strategy_rules(self):
        self.prepare()
        snap, _ = review(self.db, self.args)
        model = acct.query(snap)
        self.assertEqual(model.query("personal")["status"], "available")
        risk = model.export("risk")
        self.assertEqual(risk["status"], "expired")
        self.assertEqual([r["record_id"] for r in risk["items"]], ["risk", "risk-L", "risk-S"])
        for row, pct, count in zip(risk["items"], ("15.00", "15.00", "12.55"), (5, 5, 4), strict=True):
            self.assertEqual((row["max_drawdown_pct"], row["max_positions"], row["max_order_qty"]),
                             (pct, count, "100"))
            self.assertEqual(row["receipt_sha256"], digest(self.args["current"]["portfolio"]["decision"]))
        rendered = render(risk)
        for label in ("策略 L 的限额", "策略 S 的限额", "暂停新增风险并复核", "拒绝新增风险"):
            self.assertIn(label, rendered)

    def test_rehashed_wrong_values_are_refused_field_by_field(self):
        self.prepare()
        for key, value in {"max_order_qty":"1","max_positions":1,"max_position_pct":"1","max_gross_exposure_pct":"1","max_drawdown_pct":"1","limit_action":"pause_and_review","drawdown_action":"block_new"}.items():
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "LIMIT_CONFLICT:portal:" + key):
                review(self.db, pinned_again(self.args, {key: value}))

    def test_missing_controls_are_explicit_and_never_defaulted(self):
        self.prepare()
        for name in policy.LIMITS:
            with self.subTest(name=name):
                snap, _ = review(self.db, pinned_again(self.args, {name: None}))
                model = acct.query(snap)
                page = model.query("personal")
                self.assertEqual(page, model.export("personal"))
                self.assertEqual(page["gaps"], ["MISSING_" + name.upper()])
                self.assertEqual(page["status"], "partial")
                self.assertNotIn(name, page["items"][0])
                self.assertIn("缺少", render(page))

    def test_independent_readback_rejects_hidden_gaps_after_rehash(self):
        self.prepare()
        args = pinned_again(self.args, {"drawdown_action": None})
        snap, _ = review(self.db, args)
        del snap["gaps"]["personal"]
        with self.assertRaisesRegex(ValueError, "HIDDEN_LIMIT_GAP"):
            verify_independent(self.db, args, snap)

    def test_no_rounding_at_the_percent_to_basis_point_boundary(self):
        self.prepare()
        for value in ("15", "15.0", "15.00", "15.000000"):
            self.assertEqual(review(self.db, pinned_again(self.args, {"max_drawdown_pct": value}))[1]["status"],
                             "matched_records")
        for value in ("15.000001", "14.999999", "0.15", "1500", "NaN", "15%", "-15", 15, True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                review(self.db, pinned_again(self.args, {"max_drawdown_pct": value}))

    def test_strategy_change_not_excused_by_valid_account_totals(self):
        self.prepare()
        replace_risk(self.args, "strategy_limits", max_positions=4)
        with self.assertRaisesRegex(ValueError, "LIMIT_CONFLICT:L.strategy_limits:max_positions"):
            review(self.db, self.args)

    def test_agreement_of_portal_and_risk_does_not_override_original_research_policy(self):
        self.prepare()
        replace_risk(self.args, "account_limits", max_drawdown_bps=1200)
        with self.assertRaisesRegex(ValueError, "LIMIT_CONFLICT:L.account_limits:max_drawdown_pct"):
            review(self.db, pinned_again(self.args, {"max_drawdown_pct": "12"}))

    def test_independent_limit_rows_must_keep_their_strategy_and_receipt(self):
        self.prepare()
        for edit, reason in ((dict(policy_sha256=digest("wrong")), "DISPLAY_POLICY_CONFLICT"),
                             (dict(origin_strategy_id="S", max_positions=4, max_drawdown_pct="12.55"),
                              "DUPLICATE_LIMIT_ROW"),
                             (dict(max_drawdown_pct="14.99"), "LIMIT_CONFLICT:risk:max_drawdown_pct")):
            snap, _ = review(self.db, self.args)
            snap["pages"]["risk"][1].update(edit)
            with self.subTest(edit=edit), self.assertRaisesRegex(ValueError, reason):
                verify_independent(self.db, self.args, snap)
        snap, _ = review(self.db, self.args)
        snap["pages"]["risk"].pop()
        with self.assertRaisesRegex(ValueError, "LIMIT_ROW_COVERAGE"):
            verify_independent(self.db, self.args, snap)

    def test_withdrawal_before_review_blocks_the_affected_evidence(self):
        self.prepare(writable=True)
        t = "2025-03-10T13:45:00Z"
        judgment.withdraw(self.db, "card-sec2", previous_version=1, reason="invalidated",
                          published_at=t, received_at=t, effective_at=t)
        self.db.execute("PRAGMA query_only=ON")
        snapshot = account.build_snapshot(self.db, **self.args, published_at=later(7))
        self.assertEqual(len(snapshot["pages"]["research"]), 2)
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            account.verify_snapshot(self.db, **self.args, snapshot=snapshot, expected_sha256=digest(snapshot))

    def test_switching_two_strategy_limits_cannot_hide_behind_the_same_total(self):
        self.prepare()
        snap, _ = review(self.db, self.args)
        _, left, right = snap["pages"]["risk"]
        left["max_positions"], right["max_positions"] = right["max_positions"], left["max_positions"]
        with self.assertRaisesRegex(ValueError, "LIMIT_CONFLICT:risk:max_positions"):
            verify_independent(self.db, self.args, snap)

    def test_config_valid_at_decision_must_cover_reservation_and_last_fill(self):
        self.prepare()
        for instant in ("14:00:00", "14:00:02", "14:00:06", "14:00:07"):
            with self.subTest(instant=instant), self.assertRaisesRegex(ValueError, "LIMIT_CONFIG_EXPIRED"):
                review(self.db, pinned_again(self.args, {"expires_at": "2025-03-10T" + instant + "Z"}))
        snap, _ = review(self.db, pinned_again(self.args, {"expires_at": "2025-03-10T14:00:07.000001Z"}))
        self.assertEqual(acct.query(snap).export("personal")["status"], "expired")

    def test_later_withdrawal_keeps_original_version_for_a_closed_cycle(self):
        self.prepare(writable=True)
        t = later(1)
        judgment.withdraw(self.db, "card-sec2", previous_version=1, reason="later event",
                          published_at=t, received_at=t, effective_at=t)
        self.db.execute("PRAGMA query_only=ON")
        snap, proof = review(self.db, self.args)
        self.assertEqual(proof["status"], "matched_records")
        self.assertEqual(judgment.current(self.db, "card-sec2", at=later(9))["state"], "withdrawn")
        card, = acct.query(snap).export("research", filters={"instrument_id": B})["items"]
        self.assertEqual((card["card_id"], card["version"]), ("card-sec2", 1))


class MixedHttp(unittest.TestCase):
    setUp = acct.AccountRoutes.setUp
    boot = acct.AccountRoutes.boot
    path = acct.AccountRoutes.path

    def test_reopen_checked_account_without_any_research_database(self):
        db = sqlite3.connect(":memory:")
        try:
            args = inputs(db)
            db.execute("PRAGMA query_only=ON")
            snap, proof = review(db, args)
        finally:
            db.close()
        self.pin, self.query = acct.register(self.state, snap, proof, args["now"])

        def inspect(request):
            def fetch(**filters):
                code, payload = request(self.path(snapshot_sha256=self.pin, **filters))
                self.assertEqual(code, 200, payload)
                return json.loads(payload)
            export = fetch(export=1)["pages"]
            self.assertEqual(len(export), 15)
            for page in ("research", "opportunities", "portfolio", "risk", "holdings", "performance",
                         "personal", "execution", "overview"):
                self.assertEqual(fetch(page=page), export[page])
                for item in export[page]["items"]:
                    detail = fetch(page=page, record_id=item["record_id"], export=1)
                    self.assertEqual(detail["items"], [item])
            card = fetch(page="research", filters='{"instrument_id":"sec2"}')["items"][0]
            op = fetch(page="opportunities", record_id=card["record_id"])["items"][0]
            self.assertEqual(card["source_sha256"], op["source_sha256"])
            self.assertEqual(len(fetch(page="risk", filters='{"origin_strategy_id":"L"}')["items"]), 1)
            self.assertEqual(request(self.path(page="risk", account_id="other"))[0], 403)
            self.assertEqual(request(self.path(page="risk", snapshot_sha256=digest("changed")))[0], 409)
        self.boot(inspect)
