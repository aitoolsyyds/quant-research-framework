"""End-to-end provenance on two fictional stocks. All journals stay in memory."""
from copy import deepcopy
import json
import sqlite3
import unittest

import test_acceptance_portfolio as pf
import test_quant_factors as fc
import test_quant_integration as qa
import test_quant_ranking as ranks
from domains.portal.execution import execution_rows
from domains.control.contracts import digest
from domains.quant import factors, service, targets
from test_acceptance_portfolio import A, B, START, DECISION, OPEN, END, later


def score_source(*, with_details=False):
    def march(x):
        return json.loads(json.dumps(x).replace("2025-01-", "2025-03-"))
    stamp = march(fc.t(7))
    pool = factors.historical_pool(march(fc.scope((A, B))), march([fc.listing(A), fc.listing(B)]),
                                   as_of=stamp)
    computed = factors.compute_factor(factors.freeze_factor(fc.definition()), pool,
        march([fc.price(A, 101, 7), fc.price(B, 103, 7)]), calendar=march(fc.calendar(7)),
        cleaning=fc.CLEAN, batch_id="b1", code_version="test", valid_until=march(fc.t(11)))
    if with_details:
        return computed
    batch = computed["batch"]
    return dict(batch=batch, expected_sha256=batch["sha256"], period_id="p1",
                published_at=stamp, received_at=stamp, excluded_symbols={})


def proposal(strategy, scores, carry):
    long = strategy == "L"
    p = qa.bundle({A: 1, B: 3}, held={A: 4 if long else 3}, prices={A: 1000, B: 1000},
                  k=2 if long else 1, budget_cents=8000 if long else 3000,
                  weighting="inverse_volatility" if long else "equal")
    raw = json.dumps(p)
    for old, new in [(ranks.BEFORE, "2025-03-01T00:00:00Z"), (ranks.AT, DECISION),
                     (ranks.SIGNAL, START), (ranks.END, END)]:
        raw = raw.replace(old, new)
    p = json.loads(raw)
    plan, market = p["inputs"]["plan"], p["inputs"]["market"]
    market["scope"]["version"] = scores["scope_version"]
    for item in market["mappings"]:
        item["symbol"] = "S" + item["security_id"]
    market["calendar"].update(coverage_start="2025-03-10", coverage_end="2025-03-10",
        closed_dates=[], sessions=[dict(date="2025-03-10", open=OPEN,
                                        close="2025-03-10T16:00:00-04:00", half_day=False)])
    p["inputs"]["batches"] = [deepcopy(scores)]
    plan.update(path="value" if long else "short_term", factors=[ranks.factor(scores)],
                horizon=scores["horizon"])
    for item in [p["expected"], plan, p["snapshot"]]:
        item.update(account_id="account1", portfolio_id="p"+strategy, strategy_id=strategy)
    for item in [p["expected"], plan]:
        item.update(run_id="run1", config_id="config1")
    p["snapshot"].update(snapshot_id="book1", source_ref="book1", nav_cents=10000,
                         cash_cents=6000 if long else 7000, version=1+int(carry))
    p["expected"].update(snapshot_id="book1", snapshot_version=1+int(carry))
    if long and carry:
        p["snapshot"].update(pending=pf.targets(True)["account"]["pending"], frozen_cents=2004)
    p["policy"]["config_id"] = "config1"
    for quote, vol in zip(p["quotes"]["rows"], ("1", "3"), strict=True):
        quote["natr14"] = vol
    for key in ("snapshot", "quotes", "policy"):
        p["expected"][key + "_sha256"] = digest(p[key])
    return qa.rerank(p)


def journal(db, packet):
    req = packet["request"]
    current = {k: req[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
    current.update(as_of=DECISION, prices={A: "10.00", B: "10.00"},
                   active_refs=[leg["score_ref"] for leg in req["legs"] if leg["score_ref"]])
    return targets.receive(db, packet, expected=req, current=current, at=DECISION)


def link(data):
    args = data["portfolio"]
    plan = args["planning"]
    plan["request"]["inputs_sha256"] = digest([plan["portal"], plan["account"], plan["strategies"]])
    target = pf.net_targets(**plan)["target_id"]
    args["attribution"]["target_id"] = target
    risk = args["risk"]
    risk["trusted"]["active_refs"] = {}
    for order in risk["orders"]:
        order["target_id"] = target
        key = order["report_ref"]
        row = risk["reports"][key]
        row["target_id"] = target
        if row["score_ref"]:
            risk["trusted"]["active_refs"][row["score_ref"]] = END
        risk["trusted"]["reports"][key] = digest(row)
    args["decision"] = pf.assess_plan(**risk)
    assert args["decision"]["decision"] == "allow", args["decision"]["reason"]
    chain = args["inputs"]["evidence"]["comparison"]["chain"]
    chain["score"]["source_sha256"] = digest(risk["reports"])
    chain["target"]["source_sha256"] = target
    chain["risk"]["source_sha256"] = digest(args["decision"])
    data["portfolio"] = pf.delivery(args)
    pages = data["portfolio"]["view"]["pages"]
    if len(args["attribution"]["events"]) == 4:
        for name, items in pf.combined_pages()["view"]["pages"].items():
            if name not in ("performance", "execution"):
                pages[name] = items
                for item in items:
                    if "target_id" in item:
                        item["target_id"] = target
        pages["risk"][0]["receipt_sha256"] = digest(args["decision"])
    pages["execution"] = execution_rows(args["inputs"], risk, args["decision"], prior={})
    return data


def archive_net(db, planning, sources):
    original = qa.net_originals(db, planning, sources)
    archived = deepcopy(original)
    plan = service.net_review(db, **planning, resolve=lambda *_: deepcopy(original))
    return plan, archived


def fixture(db, carry=False, tail="filled"):
    service.install(db)
    db.execute("BEGIN")
    raw = score_source()
    scores = factors.score_manifest(**raw)
    args = pf.bundle(carry=carry, tail=tail)
    plan = args["planning"]
    qa.bind_members(db, plan)
    plan["account"]["version"] = args["risk"]["account"]["version"]
    sources, legs = {}, {}
    for row in plan["strategies"]:
        sid = row["strategy_id"]
        p = proposal(sid, scores, carry)
        packet = service.propose(**p)["packet"]
        sources[sid] = dict(proposal=p, receipt=journal(db, packet), references={})
        row.update(source_ref=packet["sha256"], published_at=DECISION, available_at=DECISION,
                   read_at=DECISION)
        for leg in packet["request"]["legs"]:
            i = leg["instrument_id"]
            row["positions"][i]["reason"] = leg["reason"]
            legs[sid, i] = leg
    for order in args["risk"]["orders"]:
        order.update(judgment_id=None, judgment_version=None)
        leg = legs[order["strategy_id"], order["instrument_id"]]
        args["risk"]["reports"][order["report_ref"]].update(route="quant", judgment_ref=None,
            judgment_id=None, judgment_version=None, score_ref=leg["score_ref"])
    data = link(dict(portfolio=args, sources=sources, batches={"b1": dict(manifest=raw, withdrawn_at=None)}))
    _, data["origin"] = archive_net(db, plan, sources)
    return data


def pins(data):
    return dict(portfolio=pf.pins_for(data["portfolio"]), sources=digest(data["sources"]),
                batches=digest(data["batches"]), origin=digest(data["origin"]))


def verify(db, data, trusted=None):
    from domains.acceptance.net_sources import verify_net_sources
    return verify_net_sources(db, **data, trusted=trusted or pins(data), host={}, now=later(9))


class CombinedSources(unittest.TestCase):
    def case(self, *args, **kwargs):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        return db, fixture(db, *args, **kwargs)

    def test_two_virtual_books_three_new_orders_and_six_pages(self):
        db, data = self.case()
        before = db.total_changes
        result = verify(db, data)
        self.assertEqual(db.total_changes, before)
        self.assertEqual(verify(db, data), result)
        self.assertEqual(len(result["current_orders"]), 3)
        self.assertEqual(result["missing_prior_admissions"], [])
        self.assertEqual(list(result["manifests"]), ["b1"])
        self.assertEqual(result["delivery"]["positions"], {A: 6, B: 5})
        self.assertEqual(result["delivery"]["nav_cents"], 19987)
        self.assertEqual(len(result["delivery"]["page_status"]), 6)
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(result["business"], "unverified")
        left, right = (result["current_orders"]["order-" + s + "-sec2"] for s in "LS")
        self.assertEqual(left["score_ref"], right["score_ref"])
        self.assertNotEqual(left["packet_sha256"], right["packet_sha256"])

        db.execute("CREATE TEMP TABLE inv_policy_record AS SELECT * FROM main.inv_policy_record")
        db.execute("DELETE FROM temp.inv_policy_record")
        self.assertEqual(verify(db, data), result)
        db.execute("INSERT INTO temp.inv_policy_record SELECT * FROM main.inv_policy_record")
        db.execute("DELETE FROM main.inv_policy_record WHERE key='pS'")
        before = db.total_changes
        with self.assertRaisesRegex(ValueError, "MISSING_PORTFOLIO"):
            verify(db, data)
        self.assertEqual(db.total_changes, before)

    def test_prior_reservation_not_relabelled(self):
        db, data = self.case(True)
        result = verify(db, data)
        key = "order-L-sec2"
        self.assertNotIn(key, result["current_orders"])
        self.assertEqual(result["missing_prior_admissions"], [key])
        self.assertEqual(result["carried_orders"][key]["remaining"], {"L": 2})
        self.assertEqual(result["carried_orders"][key]["reserved_cents"], 2004)

    def test_partial_fill_and_cancel_keep_the_source(self):
        for tail in ("open", "cancel"):
            with self.subTest(tail=tail):
                db, data = self.case(True, tail)
                result = verify(db, data)
                self.assertEqual(result["delivery"]["open_orders"],
                                 {"order-S-sec2": 1} if tail == "open" else {})
                self.assertEqual(result["current_orders"]["order-S-sec2"]["strategy_id"], "S")
                self.assertEqual(result["delivery"]["nav_cents"], 19989)

    def test_new_order_uses_another_instruments_active_score(self):
        db, data = self.case()
        reports = data["portfolio"]["risk"]["reports"]
        reports["report-S-sec2"]["score_ref"] = reports["report-S-sec1"]["score_ref"]
        link(data)
        self.assertEqual(pf.inspect(data["portfolio"])["cash_cents"], 8987)
        with self.assertRaisesRegex(ValueError, "ORDER_LEG_REFERENCE"):
            verify(db, data)

    def test_shared_digest_for_different_strategy_is_not_packet_identity(self):
        db, data = self.case()
        plan = data["portfolio"]["planning"]
        left, right = plan["strategies"]
        left["source_ref"], right["source_ref"] = right["source_ref"], left["source_ref"]
        with self.assertRaisesRegex(ValueError, "STRATEGY_TARGET_REFERENCE"):
            verify(db, link(data))

    def test_change_target_reason_and_reseal_every_downstream_receipt(self):
        db, data = self.case()
        data["portfolio"]["planning"]["strategies"][1]["positions"][A]["reason"] = "other"
        with self.assertRaisesRegex(ValueError, "STRATEGY_TARGET_CONFLICT"):
            verify(db, link(data))

    def test_mismatched_raw_score_delivery(self):
        db, data = self.case()
        data["batches"]["b1"]["manifest"]["period_id"] = "p2"
        with self.assertRaisesRegex(ValueError, "SCORE_SOURCE_CONFLICT"):
            verify(db, data)

    def test_score_withdrawn_between_reservation_and_last_partial_fill(self):
        db, data = self.case()
        data["batches"]["b1"]["withdrawn_at"] = "2025-03-10T14:00:07Z"
        with self.assertRaisesRegex(ValueError, "SCORE_WITHDRAWN_OR_EXPIRED"):
            verify(db, data)
        data["batches"]["b1"]["withdrawn_at"] = "2025-03-10T14:00:07.000001Z"
        self.assertEqual(verify(db, data)["delivery"]["cash_cents"], 8987)

    def test_missing_batch_even_if_all_reports_match(self):
        db, data = self.case()
        data["batches"].clear()
        with self.assertRaisesRegex(ValueError, "BATCH_COVERAGE"):
            verify(db, data)

    def test_missing_strategy_with_no_new_order(self):
        db, data = self.case(True)
        del data["sources"]["L"]
        with self.assertRaisesRegex(ValueError, "STRATEGY_COVERAGE"):
            verify(db, data)

    def test_wrong_revision_of_shared_account(self):
        db, data = self.case(True)
        data["portfolio"]["planning"]["account"]["version"] = 1
        with self.assertRaisesRegex(ValueError, "ACCOUNT_REVISION"):
            verify(db, link(data))

    def test_pending_deadline_differs_between_strategy_and_current_book(self):
        db, data = self.case(True)
        for row in (data["portfolio"]["planning"]["account"]["pending"][0],
                    data["portfolio"]["risk"]["account"]["pending"][0]):
            row["expires_at"] = "2025-03-10T19:30:00Z"
        risk = data["portfolio"]["risk"]
        risk["trusted"]["account"] = digest(risk["account"])
        with self.assertRaisesRegex(ValueError, "CARRY_TERMS"):
            verify(db, link(data))

    def test_bad_independent_pin(self):
        db, data = self.case()
        expected = pins(data)
        data["batches"]["b1"]["withdrawn_at"] = later(0)
        with self.assertRaisesRegex(ValueError, "BATCHES_UNVERIFIED_OR_REVISED"):
            verify(db, data, expected)

    def test_mixing_another_run(self):
        db, data = self.case()
        data["sources"]["L"]["proposal"]["inputs"]["plan"]["run_id"] = "another"
        with self.assertRaisesRegex(ValueError, "STRATEGY_SCOPE"):
            verify(db, data)

    def test_missing_target_record_despite_valid_receipt(self):
        db, data = self.case()
        key = data["sources"]["S"]["receipt"]["intent_key"]
        db.execute("CREATE TEMP TABLE quant_targets AS SELECT * FROM main.quant_targets")
        db.execute("DELETE FROM main.quant_targets WHERE intent_key=?", (key,))
        with self.assertRaisesRegex(ValueError, "MISSING_TARGET_RECEIPT"):
            verify(db, data)

    def test_missing_net_receipt_cannot_be_created_by_readback(self):
        db, data = self.case()
        db.execute("DROP TABLE main.quant_net_origins")
        before = db.total_changes
        with self.assertRaisesRegex(ValueError, "NET_REGISTER_MISSING"):
            verify(db, data)
        self.assertEqual(db.total_changes, before)
        db, data = self.case()
        db.execute("CREATE TEMP TABLE quant_net_reviews AS SELECT * FROM main.quant_net_reviews")
        db.execute("DELETE FROM main.quant_net_reviews")
        before = db.total_changes
        with self.assertRaisesRegex(ValueError, "NO_NET_RECEIPT"):
            verify(db, data)
        self.assertEqual(db.total_changes, before)

    def test_net_receipt_changed_with_its_digest(self):
        db, data = self.case()
        stored = json.loads(db.execute("SELECT payload FROM quant_net_reviews").fetchone()[0])
        stored["account_target"]["positions"][B]["target"] += 1
        db.execute("UPDATE quant_net_reviews SET payload=?,output_sha256=?", (json.dumps(stored), digest(stored)))
        with self.assertRaisesRegex(ValueError, "NET_RECEIPT_CONFLICT"):
            verify(db, data)

    def test_wrong_net_input_hash(self):
        db, data = self.case()
        db.execute("UPDATE quant_net_reviews SET input_sha256=?", (digest("other"),))
        with self.assertRaisesRegex(ValueError, "NET_INPUT_CONFLICT"):
            verify(db, data)

    def test_requires_stable_read_transaction(self):
        db, data = self.case()
        db.commit()
        with self.assertRaisesRegex(ValueError, "SNAPSHOT_TRANSACTION_REQUIRED"):
            verify(db, data)
